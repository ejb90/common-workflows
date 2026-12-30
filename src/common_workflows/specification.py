"""Safe composition of trusted YAML workflow specifications."""

import os
import re
import shlex
from dataclasses import dataclass
from dataclasses import field as dataclass_field
from pathlib import Path
from typing import Any, Literal, TypedDict, cast

import yaml
from yaml.nodes import MappingNode, Node, ScalarNode, SequenceNode

from .models import (
    MAX_DEPTH,
    MAX_STEPS,
    Archive,
    BashScheduler,
    Iterator,
    Scheduler,
    SlurmScheduler,
    Task,
    Workflow,
    resolve,
)
from .parameter_space import ParameterSpace
from .suite import Suite

type Mapping = dict[str, Any]
_TAG = "tag:yaml.org,2002:"
_REFERENCE = re.compile(r"^cfg(?:\.[A-Za-z_][A-Za-z_0-9-]*)+$")
_TOKEN = re.compile(r"\{\{\{\{|\}\}\}\}|\{\{.*?\}\}", re.DOTALL)
_MAX_RENDERED = 1_000_000
_ATTEMPT = re.compile(r"\{\{attempt:([A-Za-z_][A-Za-z_0-9]*)(:shquote)?\}\}")


@dataclass(frozen=True)
class _AttemptInput:
    name: str


def bind_attempt_commands(commands: list[str]) -> tuple[list[str], dict[str, str]]:
    """Capture named inputs once, on the submission host, for one claimed attempt."""
    names = {match.group(1) for command in commands for match in _ATTEMPT.finditer(command)}
    values: dict[str, str] = {}
    for name in sorted(names):
        if name not in os.environ:
            raise ValueError(f"attempt environment variable {name!r} is unset")
        value = os.environ[name]
        if len(value) > _MAX_RENDERED or "\0" in value:
            raise ValueError(f"invalid attempt environment value for {name!r}")
        values[name] = value

    def substitute(match: re.Match[str]) -> str:
        value = values[match.group(1)]
        return shlex.quote(value) if match.group(2) else value

    return [_ATTEMPT.sub(substitute, command) for command in commands], values


class SuiteFilters(TypedDict, total=False):
    names: list[str]
    keywords: list[str]
    keyword_logic: Literal["and", "or"]
    filter_logic: Literal["and", "or"]


@dataclass
class SpecificationMetadata:
    cfg: Mapping = dataclass_field(default_factory=dict)
    config_references: dict[str, list[str]] = dataclass_field(default_factory=dict)
    has_cfg: bool = False
    attempt_inputs: list[str] = dataclass_field(default_factory=list)


def _mapping(value: object, where: str) -> Mapping:
    if isinstance(value, dict):
        return cast(Mapping, value)
    raise ValueError(f"{where} must be a mapping")


def _read(path: Path) -> Mapping:
    return _parse_yaml(path.read_text(encoding="utf-8"), path)


def _parse_yaml(text: str, path: Path, *, bind_inputs: bool = True) -> Mapping:
    # Count expanded nodes, including every alias use, before building Python models.
    loader = yaml.SafeLoader(text)
    remaining = 200_000

    def visit(
        node: Node, depth: int, location: tuple[str, ...] = (), rebase: bool = bind_inputs
    ) -> Any:
        nonlocal remaining
        remaining -= 1
        if remaining < 0 or depth > 2 * MAX_DEPTH + 10:
            raise ValueError("YAML nesting or alias expansion limit exceeded")
        if isinstance(node, MappingNode) and node.tag == _TAG + "map":
            result: Mapping = {}
            for key_node, child in node.value:
                # PyYAML treats the YAML 1.2 retry key "on" as a boolean.
                key = visit(key_node, depth + 1)
                if (
                    key is True
                    and key_node.value == "on"
                    and (not location or location[-1] == "retry")
                ):
                    key = "on"
                if not isinstance(key, str) or not key:
                    raise ValueError("YAML keys must be non-empty strings")
                if key in result:
                    raise ValueError(f"duplicate YAML key {key!r} at {key_node.start_mark}")
                axis_values = key == "values" and location[-2:-1] == ("axes",)
                result[key] = visit(child, depth + 1, (*location, key), rebase and not axis_values)
            # Lists are replaced as a whole. Bind sources in this layer, even
            # for inline steps nested inside an enclosing workflow's task list.
            inputs = result.get("inputs")
            if rebase and isinstance(inputs, list):
                for item in inputs:
                    if (
                        isinstance(item, dict)
                        and "producer" not in item
                        and isinstance(item.get("source"), str)
                    ):
                        if not item["source"].strip():
                            raise ValueError("input source cannot be empty")
                        if "{{" not in item["source"]:
                            item["source"] = str(path.parent / item["source"])
            if rebase:
                directories = result.get("directories")
                if isinstance(directories, list):
                    for index, directory in enumerate(directories):
                        if isinstance(directory, str):
                            if not directory.strip():
                                raise ValueError("suite directory cannot be empty")
                            if "{{" not in directory:
                                directories[index] = str(path.parent / directory)
            return result
        if isinstance(node, SequenceNode) and node.tag == _TAG + "seq":
            return [visit(child, depth + 1, location, rebase) for child in node.value]
        if isinstance(node, ScalarNode) and node.tag in {
            _TAG + t for t in ("str", "bool", "int", "float")
        }:
            return loader.construct_object(node)
        raise ValueError(f"null or unsupported YAML tag {node.tag!r} at {node.start_mark}")

    try:
        root = loader.get_single_node()
        if root is None:
            raise ValueError("empty YAML document")
        return _mapping(visit(root, 0), str(path))
    finally:
        loader.dispose()


def _origin_key(keys: tuple[str, ...]) -> str:
    return ".".join(part.replace(".", r"\.") for part in keys)


def _merge(
    target: Mapping,
    layer: Mapping,
    origins: dict[str, str],
    path: Path,
    prefix: tuple[str, ...] = (),
) -> None:
    for key, value in layer.items():
        keys = (*prefix, key)
        location = _origin_key(keys)
        if isinstance(value, dict) and "$remove" in value:
            if len(value) != 1 or value["$remove"] is not True or key not in target:
                raise ValueError(f"invalid removal at {location}")
            del target[key]
            for field in list(origins):
                if field == location or field.startswith(location + "."):
                    del origins[field]
            continue
        if key in target and any(
            isinstance(target[key], t) != isinstance(value, t) for t in (dict, list)
        ):
            raise ValueError(f"incompatible override at {location}")
        if isinstance(value, dict):
            _merge(target.setdefault(key, {}), value, origins, path, keys)
        else:
            match keys:
                case ("workflow" | "suite" | "parameter_space", "database", "path") | (
                    "workflows" | "suites",
                    _,
                    "database",
                    "path",
                ):
                    if isinstance(value, str):
                        if not value.strip():
                            raise ValueError("database path cannot be empty")
                        if "{{" not in value:
                            value = str(path.parent / value)
            target[key] = value
            origins[location] = str(path)


def _interpolate(
    data: Mapping, origins: dict[str, str], metadata: SpecificationMetadata
) -> Mapping:
    """Resolve the deliberately small cfg expression language on the host."""
    cfg = _mapping(data.get("cfg", {}), "cfg")
    resolved: dict[tuple[str, ...], Any] = {}
    active: set[tuple[str, ...]] = set()

    def origin(parts: tuple[str, ...]) -> str:
        for size in range(len(parts), 0, -1):
            key = _origin_key(parts[:size])
            found = origins.get(key)
            if found is not None:
                return found
            for field, source in origins.items():
                if field.startswith(key + "."):
                    return source
        return "<unknown file>"

    def fail(parts: tuple[str, ...], reason: str) -> ValueError:
        return ValueError(f"{origin(parts)}: {_origin_key(parts)}: {reason}")

    def config(parts: tuple[str, ...], depth: int, site: tuple[str, ...] | None = None) -> Any:
        if depth > 2 * MAX_DEPTH + 10:
            raise fail(("cfg", *parts), "configuration reference depth limit exceeded")
        if parts in active:
            raise fail(("cfg", *parts), "cyclic configuration reference")
        if parts in resolved:
            return resolved[parts]
        value: Any = cfg
        for part in parts:
            if not isinstance(value, dict) or part not in value:
                raise fail(
                    site or ("cfg", *parts), f"missing configuration key cfg.{'.'.join(parts)}"
                )
            value = value[part]
        active.add(parts)
        try:
            result = render(value, ("cfg", *parts), depth + 1)
            resolved[parts] = result
            return result
        finally:
            active.remove(parts)

    def scalar(value: Any, parts: tuple[str, ...]) -> str:
        if not isinstance(value, (str, int, float, bool)):
            raise fail(parts, "configuration reference must be a scalar")
        result = str(value)
        if len(result) > _MAX_RENDERED:
            raise fail(parts, "rendered value exceeds size limit")
        return result

    def expression(token: str, parts: tuple[str, ...], depth: int) -> tuple[Any, bool]:
        pieces = [piece.strip() for piece in token[2:-2].split("|")]
        if len(pieces) > 2 or not _REFERENCE.fullmatch(pieces[0]):
            raise fail(parts, f"unsupported configuration expression {token!r}")
        if len(pieces) == 2 and pieces[1] != "shquote":
            raise fail(parts, f"unsupported configuration expression {token!r}")
        value = config(tuple(pieces[0].split(".")[1:]), depth + 1, parts)
        if parts[:1] != ("cfg",):
            metadata.config_references.setdefault(_origin_key(parts), []).append(pieces[0])
        if isinstance(value, _AttemptInput):
            if "commands" not in parts or parts[:1] == ("cfg",):
                raise fail(
                    parts, "attempt-bound environment references are supported only in commands"
                )
            return f"{{{{attempt:{value.name}{':shquote' if len(pieces) == 2 else ''}}}}}", False
        if len(pieces) == 2:
            if "commands" not in parts:
                raise fail(parts, "shquote is supported only in commands")
            return shlex.quote(scalar(value, parts)), True
        return value, False

    def string(value: str, parts: tuple[str, ...], depth: int) -> Any:
        matches = list(_TOKEN.finditer(value))
        if not matches:
            if "{{" in value or "}}" in value:
                raise fail(parts, "unclosed or unsupported configuration marker")
            return value
        fragments: list[str] = []
        only_reference: Any = None
        for index, match in enumerate(matches):
            gap = value[(matches[index - 1].end() if index else 0) : match.start()]
            if "{{" in gap or "}}" in gap:
                raise fail(parts, "unclosed or unsupported configuration marker")
            fragments.append(gap)
            token = match.group()
            if token == "{{{{":
                # The rendered attempt marker is reserved for cfg references.
                # An escaped literal with the same spelling must not acquire
                # environment input semantics when the attempt is bound.
                if _ATTEMPT.match(value, match.start() + 2):
                    raise fail(parts, "escaped attempt marker is reserved")
                fragments.append("{{")
            elif token == "}}}}":
                fragments.append("}}")
            else:
                item, quoted = expression(token, parts, depth)
                if len(matches) == 1 and match.span() == (0, len(value)) and not quoted:
                    only_reference = item
                fragments.append(scalar(item, parts))
        tail = value[matches[-1].end() :]
        if "{{" in tail or "}}" in tail:
            raise fail(parts, "unclosed or unsupported configuration marker")
        fragments.append(tail)
        if only_reference is not None:
            return only_reference
        result = "".join(fragments)
        if len(result) > _MAX_RENDERED:
            raise fail(parts, "rendered value exceeds size limit")
        return result

    def render(value: Any, parts: tuple[str, ...], depth: int) -> Any:
        if depth > 2 * MAX_DEPTH + 10:
            raise fail(parts, "configuration traversal depth limit exceeded")
        if isinstance(value, str):
            return string(value, parts, depth)
        if isinstance(value, list):
            return [
                render(item, (*parts, str(index)), depth + 1) for index, item in enumerate(value)
            ]
        if isinstance(value, dict):
            if parts[:1] == ("cfg",) and "$env" in value:
                late = value.get("bind") == "attempt"
                if value.keys() != ({"$env", "bind"} if late else {"$env"}) or not isinstance(
                    value["$env"], str
                ):
                    raise fail(
                        parts,
                        "environment value must contain $env: NAME and optional bind: attempt",
                    )
                name = value["$env"]
                if not re.fullmatch(r"[A-Za-z_][A-Za-z_0-9]*", name):
                    raise fail(parts, "invalid environment variable name")
                if late:
                    if name not in metadata.attempt_inputs:
                        metadata.attempt_inputs.append(name)
                    return _AttemptInput(name)
                if name not in os.environ:
                    raise fail(parts, f"environment variable {name!r} is unset")
                captured = os.environ[name]
                if len(captured) > _MAX_RENDERED:
                    raise fail(parts, "environment value exceeds size limit")
                if _ATTEMPT.search(captured):
                    raise fail(parts, "environment value contains a reserved attempt marker")
                return captured
            return {key: render(item, (*parts, key), depth + 1) for key, item in value.items()}
        return value

    for key in cfg:
        config((key,), 0)
    metadata.has_cfg = "cfg" in data

    def describe(value: Any) -> Any:
        if isinstance(value, _AttemptInput):
            return {"$env": value.name, "bind": "attempt"}
        if isinstance(value, dict):
            return {key: describe(item) for key, item in value.items()}
        if isinstance(value, list):
            return [describe(item) for item in value]
        return value

    metadata.cfg = {key: describe(resolved[(key,)]) for key in cfg}
    result = {key: render(value, (key,), 0) for key, value in data.items() if key != "cfg"}

    def rebase(raw: Any, value: Any, parts: tuple[str, ...]) -> Any:
        if isinstance(raw, str) and "{{" in raw and isinstance(value, str):
            is_source = len(parts) >= 3 and parts[-3] == "inputs" and parts[-1] == "source"
            is_directory = len(parts) >= 2 and parts[-2] == "directories"
            is_database = len(parts) >= 2 and parts[-2:] == ("database", "path")
            if is_source or is_directory or is_database:
                declared = origin(parts)
                if declared != "<unknown file>":
                    return str(Path(declared).parent / value)
        if isinstance(raw, dict) and isinstance(value, dict):
            return {
                key: (
                    value[key]
                    if key == "source" and "producer" in raw
                    else rebase(item, value[key], (*parts, key))
                )
                for key, item in raw.items()
                if key in value
            }
        if isinstance(raw, list) and isinstance(value, list):
            return [
                rebase(item, rendered, (*parts, str(index)))
                for index, (item, rendered) in enumerate(zip(raw, value, strict=True))
            ]
        return value

    return rebase({key: value for key, value in data.items() if key != "cfg"}, result, ())


def _scheduler(data: Mapping) -> Scheduler:
    if "backend" not in data:
        raise ValueError("YAML scheduler requires an explicit backend")
    if data["backend"] == "slurm":
        return SlurmScheduler.model_validate(data)
    return BashScheduler.model_validate(data)


def _expand(
    data: Mapping,
    suite_filters: SuiteFilters | None,
    origins: dict[str, str],
    python_path: Path | None,
) -> Workflow:
    root_keys = {"workflow", "suite", "parameter_space"}
    unknown = data.keys() - (
        {"archives", "schedulers", "tasks", "workflows", "suites", "iterators"} | root_keys
    )
    if unknown:
        raise ValueError(f"unknown sections: {sorted(unknown)}")
    archives = {
        name: Archive.model_validate({**_mapping(raw, name), "name": name})
        for name, raw in _mapping(data.get("archives", {}), "archives").items()
    }

    def archive_profile(value: object) -> object:
        if isinstance(value, str):
            if value not in archives:
                raise ValueError(f"unknown archive {value!r}")
            return archives[value]
        return value

    schedulers = {
        name: _scheduler({"name": name, **_mapping(raw, name)})
        for name, raw in _mapping(data.get("schedulers", {}), "schedulers").items()
    }
    tasks = _mapping(data.get("tasks", {}), "tasks")
    groups = _mapping(data.get("workflows", {}), "workflows")
    suites = _mapping(data.get("suites", {}), "suites")
    iterators = _mapping(data.get("iterators", {}), "iterators")
    sections = {"tasks": tasks, "workflows": groups, "suites": suites, "iterators": iterators}
    section_for: dict[str, str] = {}
    for section, definitions in sections.items():
        if overlap := definitions.keys() & section_for.keys():
            raise ValueError(f"ambiguous references: {sorted(overlap)}")
        section_for.update(dict.fromkeys(definitions, section))
    roots = data.keys() & root_keys
    if len(roots) != 1:
        raise ValueError(
            "specification requires exactly one workflow, suite or parameter_space root"
        )
    root = roots.pop()
    visited: set[str] = set()
    remaining = MAX_STEPS
    has_suite = False

    def build(
        raw: object,
        stack: tuple[str, ...] = (),
        depth: int = 1,
        *,
        kind: Literal["workflow", "suite", "parameter_space"] | None = None,
        location: tuple[str, ...] = (),
    ) -> Task | Workflow:
        nonlocal has_suite, remaining
        if isinstance(raw, str):
            raw = {"ref": raw}
        fields = dict(_mapping(raw, "step"))
        if kind is None:
            for wrapper in ("suite", "parameter_space"):
                if wrapper in fields:
                    if fields.keys() != {wrapper}:
                        raise ValueError(f"{wrapper} wrapper must contain only {wrapper}")
                    return build(
                        fields[wrapper], stack, depth, kind=wrapper, location=(*location, wrapper)
                    )
        remaining -= 1
        if remaining < 0 or depth > MAX_DEPTH:
            raise ValueError("workflow expansion limit exceeded")

        workflow = kind == "workflow" or "tasks" in fields
        iterator = "body" in fields
        suite = kind == "suite"
        if "ref" in fields:
            if kind == "parameter_space":
                raise ValueError("parameter_space requires an inline definition")
            ref = fields.pop("ref")
            if fields.keys() - {"key"}:
                raise ValueError("only key can override a step reference")
            if not isinstance(ref, str) or ref not in section_for:
                raise ValueError(f"unknown step reference {ref!r}")
            if ref in stack:
                raise ValueError(f"recursive workflow: {' -> '.join((*stack, ref))}")
            stack = (*stack, ref)
            visited.add(ref)
            section = section_for[ref]
            fields = {"name": ref, **_mapping(sections[section][ref], ref), **fields}
            workflow = section == "workflows"
            suite = section == "suites"
            iterator = section == "iterators"
            location = (section, ref)
            if kind == "workflow" and not workflow:
                raise ValueError("expected a workflow reference")
            if kind == "suite" and not suite:
                raise ValueError("expected a suite reference")
        elif kind:
            fields.setdefault("name", "root")

        if "archive" in fields:
            selection = fields["archive"]
            fields["archive"] = (
                [archive_profile(item) for item in selection]
                if isinstance(selection, list)
                else archive_profile(selection)
            )
        retry: Mapping = {}
        if "retry" in fields:
            retry = dict(_mapping(fields["retry"], "retry"))
            fields["retry"] = retry
        for options in (fields, retry):
            profile = options.get("scheduler")
            if isinstance(profile, str):
                if profile not in schedulers:
                    raise ValueError(f"unknown scheduler {profile!r}")
                options["scheduler"] = schedulers[profile]
            elif profile is not None:
                options["scheduler"] = _scheduler(_mapping(profile, "scheduler"))

        if iterator:
            fields["body"] = build(
                fields.get("body"), stack, depth + 1, location=(*location, "body")
            )
            return Iterator.model_validate(fields)
        if kind == "parameter_space":
            fields["template"] = build(
                fields.get("template"), stack, depth + 1, location=(*location, "template")
            )
            space = ParameterSpace.model_validate(fields)
            for name in space.axes:
                keys = (*location, "axes", name, "values")
                # Inline steps belong to their containing replacement list.
                for length in range(len(keys), 0, -1):
                    if source := origins.get(_origin_key(keys[:length])):
                        space._axis_sources[name] = source
                        if Path(source) != python_path:
                            space._axis_directories[name] = Path(source).parent
                        break
            return space
        if suite:
            has_suite = True
            template = build(
                fields.get("workflow"),
                stack,
                depth + 1,
                kind="workflow",
                location=(*location, "workflow"),
            )
            fields.update(suite_filters or {})
            fields["workflow"] = template
            return Suite.model_validate(fields)
        if workflow:
            children = fields.get("tasks")
            if not isinstance(children, list):
                raise ValueError("workflow.tasks must be a list")
            fields["tasks"] = [
                build(child, stack, depth + 1, location=(*location, "tasks", str(index)))
                for index, child in enumerate(children)
            ]
            return Workflow.model_validate(fields)
        return Task.model_validate(fields)

    root_kind: Literal["workflow", "suite", "parameter_space"] = (
        "suite"
        if root == "suite"
        else "parameter_space"
        if root == "parameter_space"
        else "workflow"
    )
    result = build(data[root], kind=root_kind, location=(root,))
    assert isinstance(result, Workflow)
    if suite_filters is not None and not has_suite:
        raise ValueError("model selection options require a suite")
    resolve(result)
    suite_filters = None
    for name in section_for:
        if name not in visited:
            has_suite = False
            unused = build(name)
            # Validate unused definitions without discovering their model catalogues.
            if isinstance(unused, Workflow) and not has_suite:
                resolve(unused, check_producers=False)
    return result


def load_spec(
    *paths: Path,
    suite_filters: SuiteFilters | None = None,
    python: str | None = None,
    metadata: SpecificationMetadata | None = None,
) -> tuple[Workflow, dict[str, str]]:
    """Overlay YAML layers on an optional Python definition and return field origins.

    Supplying suite_filters requires a reachable suite. The given fields replace
    their YAML counterparts before any model discovery, and an empty mapping
    requires a suite while retaining every YAML filter.
    """
    if not paths and python is None:
        raise ValueError("at least one YAML file is required")
    data: Mapping = {}
    origins: dict[str, str] = {}
    python_path = None
    if python is not None:
        from .python_spec import python_layer

        python_path, layer = python_layer(python)
        _merge(data, layer, origins, python_path)
    for path in paths:
        path = Path(path).resolve()
        try:
            _merge(data, _read(path), origins, path)
        except (OSError, yaml.YAMLError, ValueError, RecursionError, LookupError) as exc:
            raise ValueError(f"{path}: {exc}") from exc
    details = metadata if metadata is not None else SpecificationMetadata()
    details.cfg = {}
    details.config_references = {}
    details.has_cfg = False
    details.attempt_inputs = []
    return _expand(
        _interpolate(data, origins, details), suite_filters, origins, python_path
    ), origins
