"""Expand one static parameter axis into independent task definitions."""

import math
import re
import shlex
from pathlib import Path
from typing import Any, Self

from pydantic import ConfigDict, Field, TypeAdapter, model_validator

from .models import MAX_STEPS, Key, RelativePath, SlurmScheduler, Task, Workflow, _Spec

type Scalar = str | int | float | bool

_IDENTIFIER = re.compile(r"[A-Za-z_][A-Za-z0-9_-]*")
_FILE_TARGET = re.compile(r"(inputs|outputs)\.(0|[1-9][0-9]*)\.(source|destination|path)")
_KEY = TypeAdapter(Key)
_PATH = TypeAdapter(RelativePath)
_SLURM_FIELDS = frozenset(
    {
        "nodes",
        "ntasks",
        "ntasks_per_node",
        "cpus_per_task",
        "memory_per_node_mb",
        "memory_per_cpu_mb",
        "wallclock",
        "partition",
        "account",
    }
)


def _environment_name(name: str) -> str:
    return name.upper().replace("-", "_")


class Parametrisation(_Spec):
    """Ordered scalar or keyed record choices for a task template."""

    model_config = ConfigDict(strict=True)
    values: list[Scalar | dict[str, Scalar]] = Field(min_length=1, max_length=MAX_STEPS - 1)
    bindings: dict[str, str] = Field(default_factory=dict)

    @model_validator(mode="after")
    def _choices(self) -> Self:
        records = isinstance(self.values[0], dict)
        keys: set[str] = set()
        for choice in self.values:
            if isinstance(choice, dict) != records:
                raise ValueError("parameter choices must be all scalars or all keyed records")
            if isinstance(choice, dict):
                key = choice.get("key")
                key = _KEY.validate_python(key, strict=True)
                if key in keys:
                    raise ValueError(f"duplicate parameter key {key!r}")
                keys.add(key)
                names: set[str] = set()
                for field in choice:
                    if not _IDENTIFIER.fullmatch(field):
                        raise ValueError(f"invalid parameter field name {field!r}")
                    name = _environment_name(field)
                    if name in names:
                        raise ValueError(f"parameter environment name collision for {field!r}")
                    names.add(name)
                values = choice
            else:
                values = {"value": choice}
            missing = self.bindings.values() - values.keys()
            if missing:
                raise ValueError(f"missing parameter fields: {', '.join(sorted(missing))}")
            for value in values.values():
                if isinstance(value, str) and "\0" in value:
                    raise ValueError("parameter values cannot contain NUL")
                if isinstance(value, float) and not math.isfinite(value):
                    raise ValueError("floating-point parameter values must be finite")
        return self

    def expand(self, task: Task, *, name: str) -> list[Task]:
        """Generate task definitions in choice order for use in a Workflow."""
        if not isinstance(task, Task):
            raise TypeError("Parametrisation.expand requires a Task template")
        _check_axis_name(name)
        axis = _validated_axis(self)
        for target in axis.bindings:
            _check_target(task, target)
        tasks: list[Task] = []
        for index, choice in enumerate(axis.values, start=1):
            key = str(choice["key"]) if isinstance(choice, dict) else f"{name}-{index}"
            values = _choice_fields(choice)
            bindings = {target: values[field] for target, field in axis.bindings.items()}
            fields = _bind_fields(task, bindings)
            _place_case(fields, key)
            if task.archive_from is None:
                fields["commands"] = [*_exports(_choice_environment(name, choice)), *task.commands]
            tasks.append(Task.model_validate(fields))
        return tasks


def _check_axis_name(name: str) -> None:
    if not _IDENTIFIER.fullmatch(name):
        raise ValueError(f"invalid parameter axis name {name!r}")


def _validated_axis(axis: Parametrisation) -> Parametrisation:
    return type(axis).model_validate({"values": axis.values, "bindings": axis.bindings})


def _choice_fields(choice: Scalar | dict[str, Scalar]) -> dict[str, Scalar]:
    return choice if isinstance(choice, dict) else {"value": choice}


def _choice_environment(name: str, choice: Scalar | dict[str, Scalar]) -> dict[str, str]:
    variable = f"CW_PARAM_{_environment_name(name)}"
    if isinstance(choice, dict):
        return {
            variable: str(choice["key"]),
            **{
                f"{variable}_{_environment_name(field)}": str(value)
                for field, value in choice.items()
                if field != "key"
            },
        }
    return {variable: str(choice)}


def _exports(environment: dict[str, str]) -> list[str]:
    return [f"export {var}={shlex.quote(value)}" for var, value in environment.items()]


def _check_target(step: Task | Workflow, target: str) -> None:
    if target == "path":
        return
    section, _, field = target.partition(".")
    if section == "scheduler" and step.scheduler is not None:
        fields = _SLURM_FIELDS if isinstance(step.scheduler, SlurmScheduler) else {"wallclock"}
        if field in fields:
            return
    match = _FILE_TARGET.fullmatch(target)
    if match:
        section, index, field = match.groups()
        fields = {"source", "destination"} if section == "inputs" else {"path"}
        if field in fields:
            items = step.inputs if section == "inputs" else step.outputs
            if int(index) >= len(items):
                raise ValueError(f"parameter binding target {target!r} is out of bounds")
            return
    raise ValueError(f"unknown parameter binding target {target!r}")


def _place_case(fields: dict[str, Any], key: str) -> None:
    fields["key"] = key
    fields["path"] = Path(key) / (fields["path"] or Path())


def _bind_fields(step: Task | Workflow, bindings: dict[str, Scalar]) -> dict[str, Any]:
    fields = step.model_dump(exclude={"tasks"})
    if isinstance(step.scheduler, SlurmScheduler):
        scheduler = fields["scheduler"]
        scheduler["wallclock"] = step.scheduler.requested_seconds
        layout = {
            field
            for field in ("nodes", "ntasks", "ntasks_per_node")
            if f"scheduler.{field}" in bindings
        }
        # Let Slurm derive a consistent topology from the bound counts.
        if layout and "ntasks" not in layout:
            scheduler.pop("ntasks")
        elif "ntasks" in layout and "ntasks_per_node" not in layout:
            scheduler.pop("ntasks_per_node")
        elif layout == {"ntasks", "ntasks_per_node"}:
            scheduler.pop("nodes")
    for index, item in enumerate(step.inputs):
        if (
            "destination" not in item.model_fields_set
            and f"inputs.{index}.destination" not in bindings
        ):
            fields["inputs"][index].pop("destination")
    for target, value in bindings.items():
        match target.split("."):
            case ["path"]:
                fields["path"] = _PATH.validate_python(value)
            case ["scheduler", field_name]:
                fields["scheduler"][field_name] = value
            case [section, item_index, field_name]:
                fields[section][int(item_index)][field_name] = value
    return fields
