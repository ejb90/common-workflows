"""Reusable specifications and validation of the static occurrence tree."""

from __future__ import annotations

import itertools
import math
import re
from abc import ABC, abstractmethod
from datetime import timedelta
from pathlib import Path
from typing import Annotated, Literal, Self

from pydantic import (
    AfterValidator,
    BaseModel,
    ConfigDict,
    Field,
    StrictBool,
    ValidationInfo,
    field_validator,
    model_validator,
)

MAX_DEPTH = 32
MAX_STEPS = 10_000


def _relative(path: Path) -> Path:
    if path.is_absolute() or not path.parts or ".." in path.parts or "\0" in str(path):
        raise ValueError(f"expected a non-empty relative path inside the workspace, got {path!s}")
    return path


def _key(value: str) -> str:
    if not value.strip() or value in (".", "..") or "/" in value or not value.isprintable():
        raise ValueError(f"invalid step key {value!r}, use a single printable path component")
    return value


RelativePath = Annotated[Path, AfterValidator(_relative)]
Key = Annotated[str, AfterValidator(_key)]


class _Spec(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)


class BashScheduler(_Spec):
    """Local Bash profile. Durations round up to whole seconds."""

    name: str = Field(default="local", min_length=1)
    backend: Literal["bash"] = "bash"
    wallclock: int | None = None

    @field_validator("wallclock", mode="before")
    @classmethod
    def _duration(cls, value: object) -> int | None:
        if value is None:
            return None
        if isinstance(value, timedelta):
            value = value.total_seconds()
        if isinstance(value, str):
            match = re.fullmatch(r"(?:(\d+)-)?(\d+):([0-5]\d):([0-5]\d)", value)
            if match:
                days, hours, minutes, seconds = map(int, match.groups("0"))
                if match[1] and hours >= 24:
                    raise ValueError("hours must be below 24 with a day prefix")
                value = ((days * 24 + hours) * 60 + minutes) * 60 + seconds
            elif re.fullmatch(r"\d+(?:\.\d+)?", value):
                value = float(value)
            else:
                raise ValueError("expected seconds, HH:MM:SS or D-HH:MM:SS")
        if (
            isinstance(value, bool)
            or not isinstance(value, (int, float))
            or value <= 0
            or (isinstance(value, float) and not math.isfinite(value))
        ):
            raise ValueError("wallclock must be positive and finite")
        return math.ceil(value)


class Input(_Spec):
    producer: str | None = None
    source: Path
    destination: RelativePath = Field(
        default_factory=lambda data: Path(data["source"].name), validate_default=True
    )
    mode: Literal["copy", "link"] = "copy"

    @field_validator("source")
    @classmethod
    def _source(cls, source: Path, info: ValidationInfo) -> Path:
        producer = info.data.get("producer")
        if producer is None:
            if not source.parts or "\0" in str(source):
                raise ValueError("expected an external source path")
            return source.absolute()
        for part in producer.split("/"):
            _key(part)
        return _relative(source)


class Output(_Spec):
    path: RelativePath
    kind: Literal["file", "directory", "any"] = "file"
    min_size: int | None = Field(default=None, ge=0, strict=True)
    contains: str | None = None
    fresh: StrictBool = False

    @model_validator(mode="after")
    def _checks(self) -> Self:
        if self.kind == "directory" and (self.contains is not None or self.min_size is not None):
            raise ValueError("file checks cannot be applied to a directory")
        return self


def _disjoint(paths: list[Path]) -> None:
    """Sorting by components keeps an ancestor immediately before a descendant."""
    ordered = sorted(paths, key=lambda path: path.parts)
    for left, right in itertools.pairwise(ordered):
        if right.is_relative_to(left):
            raise ValueError(f"conflicting destinations: {left} and {right}")


class Step(_Spec, ABC):
    name: str = Field(min_length=1)
    key: Key | None = None
    path: RelativePath | None = None
    inputs: list[Input] = Field(default_factory=list)
    outputs: list[Output] = Field(default_factory=list)
    scheduler: BashScheduler | None = None

    @property
    def address_key(self) -> str:
        return self.key or _key(self.name)

    @property
    @abstractmethod
    def children(self) -> list[Task | Workflow]:
        """The direct children of this occurrence."""

    @model_validator(mode="after")
    def _files(self) -> Self:
        if not self.name.strip():
            raise ValueError("step name cannot be blank")
        if self.key is None:
            _key(self.name)
        destinations = [item.destination for item in self.inputs]
        _disjoint(destinations + [output.path for output in self.outputs])
        return self


class Task(Step):
    commands: list[str] = Field(min_length=1)

    @field_validator("commands")
    @classmethod
    def _commands(cls, commands: list[str]) -> list[str]:
        if any(not command.strip() or "\0" in command for command in commands):
            raise ValueError("commands must be nonblank and cannot contain NUL")
        return commands

    @property
    def children(self) -> list[Task | Workflow]:
        return []


class Workflow(Step):
    tasks: list[Task | Workflow] = Field(min_length=1, max_length=MAX_STEPS)
    mode: Literal["serial", "parallel"] = "serial"
    success: Literal["all", "one", "none"] = "all"
    failure: Literal["stop", "continue"] = "stop"
    max_parallel: int | None = Field(default=None, ge=1, strict=True)

    @property
    def children(self) -> list[Task | Workflow]:
        return self.tasks

    @model_validator(mode="after")
    def _placements(self) -> Self:
        keys: set[str] = set()
        destinations = [item.destination for item in self.inputs]
        for child in self.tasks:
            key = child.address_key
            if key in keys:
                raise ValueError(f"duplicate step key {key!r} in {self.name!r}, set unique keys")
            keys.add(key)
            destinations.append(child.path or Path(key))
        _disjoint(destinations)
        return self


def _check_dependencies(steps: dict[str, Task | Workflow]) -> None:
    order = {address: i for i, address in enumerate(steps)}
    for target, step in steps.items():
        for item in step.inputs:
            source = item.producer
            if source is None:
                continue
            if source not in steps:
                raise ValueError(f"{target}: unknown producer {source!r}")
            common = Path(source)
            while not Path(target).is_relative_to(common):
                common = common.parent
            if (
                order[source] >= order[target]
                or str(common) == source
                or not isinstance(group := steps[str(common)], Workflow)
                or group.mode != "serial"
            ):
                raise ValueError(f"{target}: producer {source!r} is not guaranteed to finish first")
            if not any(
                item.source == out.path
                or (out.kind == "directory" and item.source.is_relative_to(out.path))
                for out in steps[source].outputs
            ):
                raise ValueError(f"{target}: {source} does not declare output {item.source}")


def resolve(workflow: Workflow, *, check_producers: bool = True) -> dict[str, Task | Workflow]:
    """Index occurrences in preorder, resolving directories and scheduler inheritance.

    Reusable definitions stay untouched. Source paths are relative to the producer
    for internal inputs and absolute for external inputs.
    """
    # Reject excessively large or cyclic object graphs before serialising them.
    pending: list[tuple[Step, int]] = [(workflow, 1)]
    count = 0
    while pending:
        step, depth = pending.pop()
        count += 1
        if depth > MAX_DEPTH or count > MAX_STEPS:
            raise ValueError(f"workflow exceeds depth {MAX_DEPTH} or size {MAX_STEPS}")
        if not isinstance(step, (Task, Workflow)):
            raise TypeError("expected a Task or Workflow in tasks")
        pending.extend((child, depth + 1) for child in step.children)

    # Lists can change after construction. Revalidate them and separate shared instances.
    root = Workflow.model_validate(workflow.model_dump())
    steps: dict[str, Task | Workflow] = {}

    def visit(
        node: Task | Workflow, prefix: str, base: Path, inherited: BashScheduler
    ) -> Task | Workflow:
        key = node.address_key
        address = prefix + key
        directory = base / (node.path or key)
        scheduler = node.scheduler or inherited
        occurrence = node.model_copy(update={"key": key, "path": directory, "scheduler": scheduler})
        steps[address] = occurrence
        if isinstance(occurrence, Workflow):
            occurrence.tasks[:] = [
                visit(child, address + "/", directory, scheduler) for child in occurrence.tasks
            ]
        return occurrence

    visit(root, "", Path(), BashScheduler())
    if check_producers:
        _check_dependencies(steps)
    return steps


def warnings_for(workflow: Workflow) -> list[str]:
    """Report policies whose permissive success threshold is overridden by stop."""
    return [
        f"{address}: stop on failure overrides success={step.success}"
        for address, step in resolve(workflow).items()
        if isinstance(step, Workflow) and step.failure == "stop" and step.success != "all"
    ]
