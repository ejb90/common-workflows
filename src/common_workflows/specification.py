"""Safe composition of trusted YAML workflow specifications."""

from pathlib import Path
from typing import Any

import yaml
from yaml.nodes import MappingNode, Node, ScalarNode, SequenceNode

from .models import (
    MAX_DEPTH,
    MAX_STEPS,
    BashScheduler,
    Scheduler,
    SlurmScheduler,
    Task,
    Workflow,
    resolve,
)

type Mapping = dict[str, Any]
_TAG = "tag:yaml.org,2002:"


def _mapping(value: object, where: str) -> Mapping:
    if isinstance(value, dict):
        return value
    raise ValueError(f"{where} must be a mapping")


def _read(path: Path) -> Mapping:
    return _parse_yaml(path.read_text(encoding="utf-8"), path)


def _parse_yaml(text: str, path: Path, *, bind_inputs: bool = True) -> Mapping:
    # Count expanded nodes, including every alias use, before building Python models.
    loader = yaml.SafeLoader(text)
    remaining = 200_000

    def visit(node: Node, depth: int) -> Any:
        nonlocal remaining
        remaining -= 1
        if remaining < 0 or depth > 2 * MAX_DEPTH + 10:
            raise ValueError("YAML nesting or alias expansion limit exceeded")
        if isinstance(node, MappingNode) and node.tag == _TAG + "map":
            result: Mapping = {}
            for key_node, child in node.value:
                key = visit(key_node, depth + 1)
                if not isinstance(key, str) or not key:
                    raise ValueError("YAML keys must be non-empty strings")
                if key in result:
                    raise ValueError(f"duplicate YAML key {key!r} at {key_node.start_mark}")
                result[key] = visit(child, depth + 1)
            # Lists are replaced as a whole. Bind sources in this layer, even
            # for inline steps nested inside an enclosing workflow's task list.
            inputs = result.get("inputs")
            if bind_inputs and isinstance(inputs, list):
                for item in inputs:
                    if (
                        isinstance(item, dict)
                        and "producer" not in item
                        and isinstance(item.get("source"), str)
                    ):
                        if not item["source"].strip():
                            raise ValueError("input source cannot be empty")
                        item["source"] = str(path.parent / item["source"])
            return result
        if isinstance(node, SequenceNode) and node.tag == _TAG + "seq":
            return [visit(child, depth + 1) for child in node.value]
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


def _merge(
    target: Mapping,
    layer: Mapping,
    origins: dict[str, str],
    path: Path,
    prefix: tuple[str, ...] = (),
) -> None:
    for key, value in layer.items():
        keys = (*prefix, key)
        location = ".".join(part.replace(".", r"\.") for part in keys)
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
                case ("workflow", "database", "path") | ("workflows", _, "database", "path"):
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


def _expand(data: Mapping) -> Workflow:
    unknown = data.keys() - {"schedulers", "tasks", "workflows", "workflow"}
    if unknown:
        raise ValueError(f"unknown sections: {sorted(unknown)}")
    schedulers = {
        name: _scheduler({"name": name, **_mapping(raw, name)})
        for name, raw in _mapping(data.get("schedulers", {}), "schedulers").items()
    }
    tasks = _mapping(data.get("tasks", {}), "tasks")
    groups = _mapping(data.get("workflows", {}), "workflows")
    if overlap := tasks.keys() & groups.keys():
        raise ValueError(f"ambiguous references: {sorted(overlap)}")
    templates = tasks | groups
    visited: set[str] = set()
    remaining = MAX_STEPS

    def build(
        raw: object, stack: tuple[str, ...] = (), depth: int = 1, *, root: bool = False
    ) -> Task | Workflow:
        nonlocal remaining
        remaining -= 1
        if remaining < 0 or depth > MAX_DEPTH:
            raise ValueError("workflow expansion limit exceeded")

        if isinstance(raw, str):
            raw = {"ref": raw}
        fields = dict(_mapping(raw, "step"))
        workflow = root or "tasks" in fields
        if "ref" in fields:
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
            if root and not workflow:
                raise ValueError("root must be a workflow")
        elif root:
            fields.setdefault("name", "root")

        profile = fields.get("scheduler")
        if isinstance(profile, str):
            if profile not in schedulers:
                raise ValueError(f"unknown scheduler {profile!r}")
            fields["scheduler"] = schedulers[profile]
        elif profile is not None:
            fields["scheduler"] = _scheduler(_mapping(profile, "scheduler"))

        if workflow:
            children = fields.get("tasks")
            if not isinstance(children, list):
                raise ValueError("workflow.tasks must be a list")
            fields["tasks"] = [build(child, stack, depth + 1) for child in children]
            return Workflow.model_validate(fields)
        return Task.model_validate(fields)

    result = build(data.get("workflow"), root=True)
    assert isinstance(result, Workflow)
    resolve(result)
    for name in templates:
        if name not in visited:
            unused = build(name)
            if isinstance(unused, Workflow):
                resolve(unused, check_producers=False)
    return result


def load_spec(*paths: Path) -> tuple[Workflow, dict[str, str]]:
    """Overlay YAML files from left to right, returning the workflow and field origins."""
    if not paths:
        raise ValueError("at least one YAML file is required")
    data: Mapping = {}
    origins: dict[str, str] = {}
    for path in paths:
        path = Path(path).resolve()
        try:
            _merge(data, _read(path), origins, path)
        except (OSError, yaml.YAMLError, ValueError, RecursionError, LookupError) as exc:
            raise ValueError(f"{path}: {exc}") from exc
    return _expand(data), origins
