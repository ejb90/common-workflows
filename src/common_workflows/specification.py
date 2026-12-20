"""Safe composition of trusted YAML workflow specifications."""

from pathlib import Path
from typing import Any, Literal, TypedDict, cast

import yaml
from yaml.nodes import MappingNode, Node, ScalarNode, SequenceNode

from .models import (
    MAX_DEPTH,
    MAX_STEPS,
    Archive,
    BashScheduler,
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


class SuiteFilters(TypedDict, total=False):
    names: list[str]
    keywords: list[str]
    keyword_logic: Literal["and", "or"]
    filter_logic: Literal["and", "or"]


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
                        item["source"] = str(path.parent / item["source"])
            if rebase:
                directories = result.get("directories")
                if isinstance(directories, list):
                    for index, directory in enumerate(directories):
                        if isinstance(directory, str):
                            if not directory.strip():
                                raise ValueError("suite directory cannot be empty")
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
                        value = str(path.parent / value)
            target[key] = value
            origins[location] = str(path)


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
    unknown = data.keys() - ({"archives", "schedulers", "tasks", "workflows", "suites"} | root_keys)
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
    if overlap := (tasks.keys() & groups.keys()) | ((tasks.keys() | groups.keys()) & suites.keys()):
        raise ValueError(f"ambiguous references: {sorted(overlap)}")
    roots = data.keys() & root_keys
    if len(roots) != 1:
        raise ValueError(
            "specification requires exactly one workflow, suite or parameter_space root"
        )
    root = roots.pop()
    templates = tasks | groups | suites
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
        suite = kind == "suite"
        if "ref" in fields:
            if kind == "parameter_space":
                raise ValueError("parameter_space requires an inline definition")
            ref = fields.pop("ref")
            if fields.keys() - {"key"}:
                raise ValueError("only key can override a step reference")
            if not isinstance(ref, str) or ref not in templates:
                raise ValueError(f"unknown step reference {ref!r}")
            if ref in stack:
                raise ValueError(f"recursive workflow: {' -> '.join((*stack, ref))}")
            stack = (*stack, ref)
            visited.add(ref)
            fields = {"name": ref, **_mapping(templates[ref], ref), **fields}
            workflow = ref in groups
            suite = ref in suites
            section = "workflows" if workflow else "suites" if suite else "tasks"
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
    for name in templates:
        if name not in visited:
            has_suite = False
            unused = build(name)
            # Validate unused definitions without discovering their model catalogues.
            if isinstance(unused, Workflow) and not has_suite:
                resolve(unused, check_producers=False)
    return result


def load_spec(
    *paths: Path, suite_filters: SuiteFilters | None = None, python: str | None = None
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
    return _expand(data, suite_filters, origins, python_path), origins
