"""Reusable specifications and validation of the static occurrence tree."""

from __future__ import annotations

import itertools
import math
import re
import sys
from abc import ABC, abstractmethod
from datetime import timedelta
from functools import cached_property
from pathlib import Path
from typing import Annotated, Any, ClassVar, Literal, Self, cast

from pydantic import (
    AfterValidator,
    BaseModel,
    BeforeValidator,
    ConfigDict,
    Field,
    SerializerFunctionWrapHandler,
    StrictBool,
    ValidationInfo,
    field_validator,
    model_serializer,
    model_validator,
)

from .strategies import Candidate, SearchState, Strategy, ask, tell

MAX_DEPTH = 32
MAX_STEPS = 10_000
_SOURCE_PATH = "{step_path}"
_SOURCE_ADDRESS = "{step_address}"


def _has_wildcard(component: str) -> bool:
    return any(char in component for char in "*?[")


def _render_path(value: object) -> object:
    if sys.version_info >= (3, 14):
        from string.templatelib import Template, convert

        if isinstance(value, Template):
            return "".join(
                part
                if isinstance(part, str)
                else format(convert(part.value, part.conversion), part.format_spec)
                for part in value
            )
    return value


def _relative(path: Path) -> Path:
    if path.is_absolute() or not path.parts or ".." in path.parts or "\0" in str(path):
        raise ValueError(f"expected a non-empty relative path inside the workspace, got {path!s}")
    return path


def _key(value: str) -> str:
    if not value.strip() or value in (".", "..") or "/" in value or not value.isprintable():
        raise ValueError(f"invalid step key {value!r}, use a single printable path component")
    return value


PathValue = Annotated[Path, BeforeValidator(_render_path)]
RelativePath = Annotated[PathValue, AfterValidator(_relative)]
Key = Annotated[str, AfterValidator(_key)]


def _permissions(value: object) -> int | None:
    if value is None:
        return None
    if isinstance(value, str) and re.fullmatch(r"[0-7]{3,4}", value):
        value = int(value, 8)
    if type(value) is not int or not 0 <= value <= 0o777:
        raise ValueError("permissions must be an octal string or an integer from 0 to 0o777")
    return value


def _identity(value: object) -> object:
    if value is None or (type(value) is int and 0 <= value < 2**32 - 1):
        return value
    if isinstance(value, str) and value.strip() and "\0" not in value:
        return value
    raise ValueError("expected a user or group name or a nonnegative POSIX ID")


class _Spec(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)


def _duration(value: object, info: ValidationInfo) -> int | None:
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
        raise ValueError("duration must be positive and finite")
    # A fractional site limit must never be rounded up to admit a longer job.
    return math.floor(value) if info.field_name == "max_wallclock" else math.ceil(value)


class BashScheduler(_Spec):
    """Local Bash profile. Durations round up to whole seconds."""

    name: str = Field(default="local", min_length=1)
    backend: Literal["bash"] = "bash"
    wallclock: int | None = None

    _seconds = field_validator("wallclock", mode="before")(_duration)


PositiveCount = Annotated[int, Field(strict=True, gt=0)]
SlurmName = Annotated[str, Field(pattern=r"^[a-zA-Z0-9_][a-zA-Z0-9_.-]*$")]


class SlurmScheduler(_Spec):
    """Uniform Slurm allocation. Times are seconds, memory uses Slurm's default MiB.

    The site capacities constrain the request locally. With only a task count
    supplied, use a single node. With only a node count, use one task per node.
    """

    name: str = Field(default="slurm", min_length=1)
    backend: Literal["slurm"] = "slurm"
    nodes: PositiveCount = 1
    ntasks: PositiveCount = 1
    ntasks_per_node: PositiveCount = 1
    cpus_per_task: PositiveCount = 1
    cpus_per_node: PositiveCount | None = None
    memory_per_node_mb: PositiveCount | None = None
    memory_per_cpu_mb: PositiveCount | None = None
    max_memory_per_node_mb: PositiveCount | None = None
    wallclock: int | None = None
    max_wallclock: int | None = None
    partition: SlurmName | None = None
    account: SlurmName | None = None
    array: StrictBool = True
    max_array_size: PositiveCount = 1000
    array_parallelism: PositiveCount | None = None

    _seconds = field_validator("wallclock", "max_wallclock", mode="before")(_duration)

    @cached_property
    def requested_seconds(self) -> int | None:
        """Original limit, excluded from equality and the effective allocation profile."""
        return self.wallclock

    def model_post_init(self, context: object) -> None:
        # Keep the effective profile serialisation compatible with existing snapshots.
        seconds = self.requested_seconds
        if seconds is not None:
            object.__setattr__(self, "wallclock", ((seconds + 59) // 60) * 60)

    @model_validator(mode="before")
    @classmethod
    def _layout(cls, value: object) -> object:
        if not isinstance(value, dict):
            return value
        value = cast(dict[str, Any], value)
        # Leave invalid fields untouched so strict validation identifies them.
        fields = ("nodes", "ntasks_per_node", "ntasks")
        if any(not isinstance(value[k], int) or value[k] <= 0 for k in fields if k in value):
            return value
        nodes = value.get("nodes", 1)
        per_node = value.get("ntasks_per_node", 1)
        if "ntasks" not in value:
            return {**value, "ntasks": nodes * per_node}
        total = value["ntasks"]
        if "nodes" not in value and "ntasks_per_node" in value:
            if total % per_node:
                raise ValueError("ntasks must be divisible by ntasks_per_node")
            return {**value, "nodes": total // per_node}
        if "ntasks_per_node" not in value:
            if total % nodes:
                raise ValueError("ntasks must be divisible by nodes")
            return {**value, "ntasks_per_node": total // nodes}
        if total != nodes * per_node:
            raise ValueError("ntasks must equal nodes times ntasks_per_node")
        return value

    @model_validator(mode="after")
    def _limits(self) -> Self:
        cpus = self.ntasks_per_node * self.cpus_per_task
        if self.cpus_per_node is not None and cpus > self.cpus_per_node:
            raise ValueError(f"requested {cpus} CPUs per node exceeds cpus_per_node")
        if self.memory_per_cpu_mb and self.memory_per_node_mb:
            raise ValueError("memory_per_cpu_mb and memory_per_node_mb are mutually exclusive")
        memory = self.memory_per_node_mb or cpus * (self.memory_per_cpu_mb or 0)
        if self.max_memory_per_node_mb is not None and memory > self.max_memory_per_node_mb:
            raise ValueError(f"requested {memory} MiB per node exceeds max_memory_per_node_mb")
        if self.max_wallclock is not None and (
            self.wallclock is None or self.wallclock > self.max_wallclock
        ):
            raise ValueError("specify a wallclock within max_wallclock after minute rounding")
        if self.array_parallelism is not None and not self.array:
            raise ValueError("array_parallelism requires array=true")
        return self

    def sbatch_args(self) -> list[str]:
        """Return resource options only. The dispatcher sets job and array identity."""
        flags = [
            f"--nodes={self.nodes}",
            f"--ntasks={self.ntasks}",
            f"--ntasks-per-node={self.ntasks_per_node}",
            f"--cpus-per-task={self.cpus_per_task}",
        ]
        if self.wallclock is not None:
            flags.append(f"--time={self.wallclock // 60}")
        for key, value in (
            ("partition", self.partition),
            ("account", self.account),
            ("mem", self.memory_per_node_mb),
            ("mem-per-cpu", self.memory_per_cpu_mb),
        ):
            if value is not None:
                flags.append(f"--{key}={value}")
        return flags


Scheduler = Annotated[BashScheduler | SlurmScheduler, Field(discriminator="backend")]


class Input(_Spec):
    producer: str | None = None
    source: PathValue
    source_template: StrictBool = False
    glob: StrictBool = False
    destination: PathValue = Field(
        default_factory=lambda data: Path() if data["glob"] else Path(data["source"].name),
        validate_default=True,
    )
    mode: Literal["copy", "link"] = "copy"
    permissions: str | int | None = None
    owner: str | int | None = None
    group: str | int | None = None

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

    @field_validator("destination")
    @classmethod
    def _destination(cls, destination: Path, info: ValidationInfo) -> Path:
        if (
            info.data.get("source_template")
            and not info.data.get("glob")
            and destination.name in (_SOURCE_PATH, _SOURCE_ADDRESS)
        ):
            raise ValueError("give the templated source an explicit destination")
        return (
            destination
            if info.data.get("glob") and destination == Path()
            else _relative(destination)
        )

    _permission_value = field_validator("permissions", mode="before")(_permissions)
    _identity_value = field_validator("owner", "group", mode="before")(_identity)

    @model_validator(mode="after")
    def _staging(self) -> Self:
        if self.source_template:
            if self.producer is not None:
                raise ValueError("source templates require an external source")
            parts = self.source.parts
            first_glob = next(
                (i for i, part in enumerate(parts) if self.glob and _has_wildcard(part)),
                len(parts),
            )
            placeholders = [
                i for i, part in enumerate(parts) if part in (_SOURCE_PATH, _SOURCE_ADDRESS)
            ]
            if not placeholders or placeholders[-1] >= first_glob or ".." in parts:
                raise ValueError(
                    "source templates require {step_path} or {step_address} as path components "
                    "before any wildcard and cannot contain '..'"
                )
        if self.glob:
            if self.producer is not None:
                raise ValueError("glob inputs require an external source")
            if ".." in self.source.parts or not any(map(_has_wildcard, self.source.parts)):
                raise ValueError("glob sources need a wildcard and cannot contain '..'")
        if self.mode == "link" and any(
            setting is not None for setting in (self.permissions, self.owner, self.group)
        ):
            raise ValueError("permissions, owner and group require copy mode")
        return self

    @model_serializer(mode="wrap")
    def _serialize(self, handler: SerializerFunctionWrapHandler) -> dict[str, object]:
        # Old snapshots compare the resolved model against the saved fields.
        fields = cast(dict[str, object], handler(self))
        for name in ("source_template", "glob", "permissions", "owner", "group"):
            if getattr(self, name) == type(self).model_fields[name].default:
                fields.pop(name, None)
        return fields


class MtimeCheck(_Spec):
    operator: Literal["lt", "le", "eq", "ge", "gt"]
    timestamp_ns: int = Field(strict=True)


class Output(_Spec):
    path: RelativePath
    kind: Literal["file", "directory", "any"] = "file"
    min_size: int | None = Field(default=None, ge=0, strict=True)
    max_size: int | None = Field(default=None, ge=0, strict=True)
    exact_size: int | None = Field(default=None, ge=0, strict=True)
    contains: str | list[str] | None = None
    contains_rule: Literal["all", "any"] = "all"
    search_from_end: StrictBool = False
    tail_bytes: int | None = Field(default=None, gt=0, strict=True)
    fresh: StrictBool = False
    mtime: MtimeCheck | None = None

    @model_validator(mode="after")
    def _checks(self) -> Self:
        sizes = (self.min_size, self.max_size, self.exact_size)
        if self.kind == "directory" and (
            self.contains is not None or any(size is not None for size in sizes)
        ):
            raise ValueError("file checks cannot be applied to a directory")
        if self.exact_size is not None and any(size is not None for size in sizes[:2]):
            raise ValueError("exact_size cannot be combined with min_size or max_size")
        if (
            self.min_size is not None
            and self.max_size is not None
            and self.min_size > self.max_size
        ):
            raise ValueError("min_size cannot exceed max_size")
        if isinstance(self.contains, list) and (not self.contains or "" in self.contains):
            raise ValueError("contains must list at least one nonempty string")
        if self.contains is None and (
            self.contains_rule != "all" or self.search_from_end or self.tail_bytes is not None
        ):
            raise ValueError("text search options require contains")
        return self

    @model_serializer(mode="wrap")
    def _serialize(self, handler: SerializerFunctionWrapHandler) -> dict[str, object]:
        fields = cast(dict[str, object], handler(self))
        for name in (
            "max_size",
            "exact_size",
            "contains_rule",
            "search_from_end",
            "tail_bytes",
            "mtime",
        ):
            if getattr(self, name) == type(self).model_fields[name].default:
                fields.pop(name, None)
        return fields


def _disjoint(paths: list[Path]) -> None:
    """Sorting by components keeps an ancestor immediately before a descendant."""
    ordered = sorted(paths, key=lambda path: path.parts)
    for left, right in itertools.pairwise(ordered):
        if right.is_relative_to(left):
            raise ValueError(f"conflicting destinations: {left} and {right}")


class ArchiveMetadata(_Spec):
    """Optional POSIX metadata for the archive container or copied outputs."""

    mode: int | None = None
    directory_mode: int | None = None
    owner: str | int | None = None
    group: str | int | None = None

    _mode_value = field_validator("mode", "directory_mode", mode="before")(_permissions)
    _identity_value = field_validator("owner", "group", mode="before")(_identity)


class Archive(_Spec):
    """Publish selected verified step outputs to a local directory."""

    name: Key
    destination: PathValue
    outputs: list[RelativePath] | None = Field(default=None, min_length=1)
    include: list[RelativePath] = Field(default_factory=list)
    exclude: list[RelativePath] = Field(default_factory=list)
    compression: Literal["gzip"] | None = None
    container: ArchiveMetadata | None = None
    contents: ArchiveMetadata | None = None

    @property
    def container_name(self) -> str:
        return self.name + (".tar.gz" if self.compression else "")

    @field_validator("destination")
    @classmethod
    def _destination(cls, path: Path) -> Path:
        if not path.name.strip() or ".." in path.parts or "\0" in str(path):
            raise ValueError("expected a dedicated archive destination")
        return path.absolute()

    @model_validator(mode="after")
    def _selection(self) -> Self:
        if self.container and self.container.directory_mode is not None:
            raise ValueError("archive container uses mode instead of directory_mode")
        if self.outputs:
            _disjoint(self.outputs)
        return self

    @model_serializer(mode="wrap")
    def _serialize(self, handler: SerializerFunctionWrapHandler) -> dict[str, object]:
        fields = cast(dict[str, object], handler(self))
        for name in ("include", "exclude", "compression", "container", "contents"):
            if not fields.get(name):
                fields.pop(name, None)
        return fields


def _archive_outputs(archives: list[Archive], outputs: list[Output]) -> None:
    declared = {output.path for output in outputs}
    if not declared:
        raise ValueError("archive requires declared outputs")
    for profile in archives:
        if missing := set(profile.outputs or []) - declared:
            raise ValueError(f"archive {profile.name} requires declared outputs: {missing}")


class IteratorInput(_Spec):
    """A private copy of the current evaluation's generated parameters."""

    from_iterator: Literal["candidate"]
    destination: RelativePath
    glob: ClassVar[bool] = False
    producer: ClassVar[None] = None


class Step(_Spec, ABC):
    name: str = Field(min_length=1)
    key: Key | None = None
    path: RelativePath | None = None
    inputs: list[Input | IteratorInput] = Field(default_factory=list)
    outputs: list[Output] = Field(default_factory=list)
    scheduler: Scheduler | None = None

    archive: Archive | list[Archive] = Field(default_factory=list)

    @property
    def archives(self) -> list[Archive]:
        return [self.archive] if isinstance(self.archive, Archive) else self.archive

    @field_validator("scheduler", mode="before")
    @classmethod
    def _profile(cls, value: object) -> object:
        if isinstance(value, dict) and "backend" not in value:
            return BashScheduler.model_validate(value)
        return value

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
        if self.archives:
            if len({profile.name for profile in self.archives}) != len(self.archives):
                raise ValueError("duplicate archive name")
            containers = {profile.destination / profile.container_name for profile in self.archives}
            if len(containers) != len(self.archives):
                raise ValueError("archive profiles must have distinct container paths")
            if not isinstance(self, Task) or self.archive_from is None:
                _archive_outputs(self.archives, self.outputs)
        destinations = [item.destination for item in self.inputs if not item.glob]
        _disjoint(destinations + [output.path for output in self.outputs])
        return self


class PayloadTimeout(_Spec):
    """Stop user commands early enough to publish their result."""

    duration: int | None = None
    reserve: int | None = None
    grace: int = 5

    _seconds = field_validator("duration", "reserve", "grace", mode="before")(_duration)

    @model_validator(mode="after")
    def _mode(self) -> Self:
        if (self.duration is None) == (self.reserve is None):
            raise ValueError("specify exactly one of duration or reserve")
        if self.reserve is not None and self.reserve <= self.grace:
            raise ValueError("timeout reserve must exceed the termination grace")
        return self

    def seconds(self, wallclock: int | None) -> int:
        if self.duration is not None:
            if wallclock is not None and self.duration + self.grace >= wallclock:
                raise ValueError("timeout duration plus grace must be below the wallclock")
            return self.duration
        assert self.reserve is not None
        if wallclock is None or self.reserve >= wallclock:
            raise ValueError(
                "timeout reserve requires an explicit wallclock larger than the reserve"
            )
        return wallclock - self.reserve


class Result(_Spec):
    """Publish staged inputs and explicitly named, verified task outputs."""

    name: Key
    include_inputs: StrictBool = True
    artifacts: dict[Key, RelativePath] = Field(default_factory=dict)
    metadata: dict[str, str] = Field(default_factory=dict)


class Restart(_Spec):
    """Restore a fixed result, optionally selecting a subset of its artifacts."""

    result: str = Field(pattern=r"^[0-9a-f]{32}$")
    include_inputs: StrictBool = True
    artifacts: list[Key] | None = None

    @model_validator(mode="after")
    def _selection(self) -> Self:
        if self.artifacts is not None and len(set(self.artifacts)) != len(self.artifacts):
            raise ValueError("duplicate restart artifact")
        return self


class CheckpointInput(_Spec):
    """Stage a verified checkpoint under a writable workspace-relative path."""

    checkpoint: Key
    destination: RelativePath


class RetryOn(_Spec):
    """Explicit failure conditions, matched as alternatives."""

    exit_codes: list[Annotated[int, Field(strict=True, ge=1, le=255)]] = Field(default_factory=list)
    timeout: StrictBool = False
    output_verification: StrictBool = False
    scheduler_states: list[
        Literal[
            "BOOT_FAIL",
            "DEADLINE",
            "FAILED",
            "NODE_FAIL",
            "OUT_OF_MEMORY",
            "PREEMPTED",
            "REVOKED",
            "TIMEOUT",
        ]
    ] = Field(default_factory=list)


def _valid_commands(commands: list[str]) -> list[str]:
    if any(not command.strip() or "\0" in command for command in commands):
        raise ValueError("commands must be nonblank and cannot contain NUL")
    return commands


class Retry(_Spec):
    """Bound attempts including the initial execution. Overrides replace whole fields."""

    max_attempts: PositiveCount = 1
    delay: int = Field(default=0, ge=0, strict=True)
    on: RetryOn | None = None
    inputs: list[Input | CheckpointInput] | None = None
    commands: Annotated[list[str], Field(min_length=1), AfterValidator(_valid_commands)] | None = (
        None
    )
    scheduler: Scheduler | None = None
    checkpoint_policy: Literal["latest_valid", "previous_attempt"] = "latest_valid"
    missing_checkpoint: Literal["fail", "initial"] = "fail"


class Task(Step):
    share_with: str | None = None
    checkpoints: dict[Key, Output] = Field(default_factory=dict)
    retry: Retry | None = None
    commands: list[str] = Field(default_factory=list)
    archive_from: str | None = None
    timeout: PayloadTimeout | None = None
    result: Result | None = None
    restart: Restart | None = None

    @model_validator(mode="after")
    def _publication(self) -> Self:
        if self.archive_from is None:
            if not self.commands:
                raise ValueError("task requires commands or archive_from")
        else:
            for component in self.archive_from.split("/"):
                _key(component)
            if not self.archives:
                raise ValueError("archive_from requires an archive profile")
            if any(
                (
                    self.commands,
                    self.inputs,
                    self.outputs,
                    self.checkpoints,
                    self.result,
                    self.restart,
                )
            ):
                raise ValueError(
                    "archive_from cannot be combined with commands, inputs, outputs, checkpoints, "
                    "result or restart"
                )
        if self.checkpoints:
            writes = {out.path for out in [*self.outputs, *self.checkpoints.values()]}
            _disjoint([item.destination for item in self.inputs if not item.glob] + list(writes))
        if self.result:
            paths = list(self.result.artifacts.values())
            _disjoint(paths)
            if missing := set(paths) - {output.path for output in self.outputs}:
                raise ValueError(f"Result artifacts must be declared outputs: {missing}")
        return self

    @model_serializer(mode="wrap")
    def _serialize(self, handler: SerializerFunctionWrapHandler) -> dict[str, object]:
        fields = cast(dict[str, object], handler(self))
        if not self.archive:
            fields.pop("archive", None)
        if not self.checkpoints:
            fields.pop("checkpoints", None)
        for key in ("share_with", "archive_from", "timeout", "result", "restart", "retry"):
            if fields.get(key) is None:
                fields.pop(key, None)
        return fields

    def timeout_seconds(self) -> int | None:
        if self.timeout is None:
            return None
        return self.timeout.seconds(self.scheduler.wallclock if self.scheduler else None)

    _commands = field_validator("commands")(_valid_commands)

    @property
    def children(self) -> list[Task | Workflow]:
        return []


def retry_task(step: Task, policy: Retry) -> Task:
    """Apply retry overrides to a resolved task. Checkpoint files are staged separately."""
    if step.archive_from is not None and (policy.commands is not None or policy.inputs is not None):
        raise ValueError("archive_from cannot have retry command or input overrides")
    scheduler = policy.scheduler or step.scheduler
    if scheduler and scheduler.backend != (step.scheduler or BashScheduler()).backend:
        raise ValueError("retry scheduler cannot change backend")
    if step.timeout:
        step.timeout.seconds(scheduler.wallclock if scheduler else None)
    inputs = step.inputs
    restart = step.restart
    destinations = []
    if policy.inputs is not None:
        # A retry replaces ordinary inputs, never the committed evaluation.
        inputs = [
            *(item for item in step.inputs if isinstance(item, IteratorInput)),
            *(item for item in policy.inputs if isinstance(item, Input)),
        ]
        restart = None
        for item in policy.inputs:
            if isinstance(item, CheckpointInput):
                if item.checkpoint not in step.checkpoints:
                    raise ValueError(f"unknown checkpoint {item.checkpoint!r}")
                destinations.append(item.destination)
    _disjoint(destinations)
    writes = {out.path for out in [*step.outputs, *step.checkpoints.values()]}
    # A checkpoint can be updated in place. Ordinary inputs must remain disjoint.
    _disjoint(
        [item.destination for item in inputs if not item.glob] + list(writes | set(destinations))
    )
    return step.model_copy(
        update={
            "scheduler": scheduler,
            "commands": policy.commands if policy.commands is not None else step.commands,
            "inputs": inputs,
            "restart": restart,
        }
    )


class Database(_Spec):
    """A new submission-host database for one run."""

    backend: Literal["sqlite"] = "sqlite"
    path: PathValue

    @field_validator("path")
    @classmethod
    def _path(cls, path: Path) -> Path:
        if not path.name.strip() or path.name == ".." or "\0" in str(path):
            raise ValueError("expected a database filename")
        return path.parent.resolve() / path.name


class SlurmMediation(_Spec):
    """Bounded end-of-job notification to the host that owns the run database."""

    command: list[str] = Field(min_length=1)
    timeout: PositiveCount = 5
    follow_up: PositiveCount = 60

    @field_validator("command")
    @classmethod
    def _command(cls, argv: list[str]) -> list[str]:
        if not argv[0].strip() or any("\0" in arg for arg in argv):
            raise ValueError("Expected a notification executable and valid arguments")
        return argv


class SharedStoreConfig(_Spec):
    backend: Literal["shared"]
    root: PathValue
    identity: str = Field(pattern=r"^[A-Za-z0-9_.-]{1,128}$")

    @field_validator("root")
    @classmethod
    def _root(cls, path: Path) -> Path:
        if not path.name or ".." in path.parts or "\0" in str(path):
            raise ValueError("expected a dedicated shared store directory")
        return path.absolute()


class RemoteStoreConfig(_Spec):
    backend: Literal["remote"]
    url: str

    @field_validator("url")
    @classmethod
    def _url(cls, value: str) -> str:
        from .remote import validate_url

        return validate_url(value)


type StoreLocation = PathValue | SharedStoreConfig | RemoteStoreConfig


class Workflow(Step):
    mediation: SlurmMediation | None = None
    database: Database | None = None
    result_store: StoreLocation | None = None

    @field_validator("result_store")
    @classmethod
    def _store_path(cls, value: StoreLocation | None) -> StoreLocation | None:
        if not isinstance(value, Path):
            return value
        if not value.name.strip() or value.name == ".." or "\0" in str(value):
            raise ValueError("expected a dedicated result_store directory")
        return value.absolute()

    tasks: list[Task | Iterator | Workflow] = Field(min_length=1, max_length=MAX_STEPS)
    mode: Literal["serial", "parallel"] = "serial"
    success: Literal["all", "one", "none"] = "all"
    failure: Literal["stop", "continue"] = "stop"
    max_parallel: int | None = Field(default=None, ge=1, strict=True)

    @model_serializer(mode="wrap")
    def _serialize(self, handler: SerializerFunctionWrapHandler) -> dict[str, object]:
        fields = cast(dict[str, object], handler(self))
        if not self.archive:
            fields.pop("archive", None)
        if self.result_store is None:
            fields.pop("result_store", None)
        if self.mediation is None:
            fields.pop("mediation", None)
        if self.database is None:
            fields.pop("database", None)
        return fields

    @property
    def children(self) -> list[Task | Workflow]:
        return self.tasks

    @model_validator(mode="after")
    def _placements(self) -> Self:
        keys: set[str] = set()
        destinations = [item.destination for item in self.inputs if not item.glob]
        for child in self.tasks:
            if isinstance(child, Workflow) and child.mediation is not None:
                raise ValueError("Only the root workflow can configure mediation")
            if isinstance(child, Workflow) and child.result_store is not None:
                raise ValueError("Only the root workflow can configure result_store")
            if isinstance(child, Workflow) and child.database is not None:
                raise ValueError("Only the root workflow can configure a database")
            key = child.address_key
            if key in keys:
                raise ValueError(f"duplicate step key {key!r} in {self.name!r}, set unique keys")
            keys.add(key)
            if not isinstance(child, Task) or child.share_with is None:
                destinations.append(child.path or Path(key))
        _disjoint(destinations)
        return self


class Observation(_Spec):
    """Select a numeric measurement from a verified output in the body."""

    producer: str
    source: RelativePath
    measurement: Key


class Iterator(Workflow):
    """A bounded search over a reusable task or workflow definition."""

    tasks: list[Task | Workflow] = Field(default_factory=list, max_length=0)
    body: Task | Workflow
    strategy: Strategy
    observation: Observation
    max_evaluations: PositiveCount
    final_files: dict[RelativePath, Input] = Field(default_factory=dict)
    outputs: list[Output] = Field(default_factory=lambda: [Output(path=Path("solution.json"))])

    @model_validator(mode="after")
    def _contract(self) -> Self:
        from .iteration import validate_body

        validate_body(self)
        if not any(
            output.path == Path("solution.json") and output.kind == "file"
            for output in self.outputs
        ):
            raise ValueError("Iterator must declare solution.json as a file output")
        declared = {output.path for output in self.outputs}
        for destination in self.final_files:
            if destination not in declared:
                self.outputs.append(Output(path=destination))
                declared.add(destination)
        if declared != {Path("solution.json"), *self.final_files} or any(
            output.kind != "file" for output in self.outputs
        ):
            raise ValueError("Iterator outputs must be solution.json and selected files")
        return self

    def ask(self, state: SearchState) -> Candidate:
        """Return the next candidate without changing the caller's state."""
        if len(state.history) >= self.max_evaluations:
            raise ValueError("Search has reached max_evaluations")
        return ask(self.strategy, state)

    def tell(self, state: SearchState, candidate: Candidate, value: float) -> SearchState:
        """Record one measured response and decide whether the search has finished."""
        return tell(self.strategy, state, candidate, value, self.max_evaluations)

    def stage_candidate(self, candidate: Candidate, directory: Path, step: Task) -> None:
        """Write the selected generated inputs to a task's workspace."""
        from .iteration import stage_candidate

        stage_candidate(self, candidate, directory, step)

    def read_observation(self, directory: Path, sha256: str) -> float:
        """Read only bytes matching the successful producer's output evidence."""
        from .iteration import read_observation

        return read_observation(self.observation, directory, sha256)


Workflow.model_rebuild()


def _check_dependencies(steps: dict[str, Task | Workflow], *, scope: str | None = None) -> None:
    order = {address: i for i, address in enumerate(steps)}

    def producer(source: str, target: str) -> Task | Workflow | None:
        # An unplaced suite may consume outputs from an enclosing serial group.
        # Full resolution checks every producer once the parent is known.
        if scope is not None and not source.startswith(scope + "/"):
            return None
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
        return steps[source]

    for target, step in steps.items():
        inputs = list(step.inputs)
        if isinstance(step, Task):
            if step.retry and step.retry.inputs:
                inputs.extend(item for item in step.retry.inputs if isinstance(item, Input))
            if step.archive_from is not None and (origin := producer(step.archive_from, target)):
                try:
                    _archive_outputs(step.archives, origin.outputs)
                except ValueError as exc:
                    raise ValueError(f"{target}: producer {step.archive_from!r}: {exc}") from exc
        for item in inputs:
            if isinstance(item, IteratorInput):
                continue
            source = item.producer
            if source is None or (origin := producer(source, target)) is None:
                continue
            if not any(
                item.source == out.path
                or (out.kind == "directory" and item.source.is_relative_to(out.path))
                for out in origin.outputs
            ):
                raise ValueError(f"{target}: {source} does not declare output {item.source}")


def _iterator_size(body: Task | Workflow) -> tuple[int, int]:
    pending = [(body, 1)]
    count = depth = 0
    while pending:
        step, current = pending.pop()
        if isinstance(step, Iterator):
            raise ValueError("Nested iterators are not supported")
        count += 1
        depth = max(depth, current)
        pending.extend((child, current + 1) for child in step.children)
    return count, depth


def _definition(
    workflow: Workflow,
    selections: dict[str, Any] | None = None,
    parameter_spaces: dict[str, Any] | None = None,
) -> Workflow:
    """Expand static helpers and freeze each placement into an ordinary workflow."""
    from .parameter_space import ParameterSpace
    from .suite import Suite

    # Reject excessively large or cyclic object graphs before serialising them.
    pending: list[tuple[Step, int]] = [(workflow, 1)]
    spaces: list[tuple[ParameterSpace, int]] = []
    count = 0
    needs_placement = False
    while pending:
        step, depth = pending.pop()
        count += 1
        if depth > MAX_DEPTH or count > MAX_STEPS:
            raise ValueError(f"workflow exceeds depth {MAX_DEPTH} or size {MAX_STEPS}")
        if not isinstance(step, (Task, Workflow)):
            raise TypeError("expected a Task or Workflow in tasks")
        if isinstance(step, Iterator):
            from .iteration import validate_body

            validate_body(step)
            body_count, body_depth = _iterator_size(step.body)
            if count + body_count * step.max_evaluations > MAX_STEPS:
                raise ValueError("Iterator exceeds workflow size limit")
            if depth + body_depth > MAX_DEPTH:
                raise ValueError("Iterator exceeds workflow depth limit")
            count += body_count * step.max_evaluations
        if any(isinstance(item, IteratorInput) for item in step.inputs):
            raise ValueError("IteratorInput is only valid inside an iterator body")
        if isinstance(step, Suite):
            needs_placement = True
            step.build()
        elif isinstance(step, ParameterSpace):
            needs_placement = True
            if not step._selection:
                spaces.append((step, depth))
                continue
        if isinstance(step.scheduler, SlurmScheduler):
            needs_placement = True
        pending.extend((child, depth + 1) for child in step.children)

    # Reserve every occurrence before allocating any grid. The traversal above
    # already counted the space itself, including when a definition is reused.
    for space, depth in spaces:
        size, height = space._size()
        if count + size - 1 > MAX_STEPS or depth + height - 1 > MAX_DEPTH:
            raise ValueError(
                f"ParameterSpace {space.address_key!r} ({space._dimensions()}) needs {size - 1} "
                f"descendants with {MAX_STEPS - count} steps remaining "
                f"(workflow size limit {MAX_STEPS}, depth {depth + height - 1}/{MAX_DEPTH})"
            )
        count += size - 1
    for space, _ in spaces:
        space.build()

    # Lists can change after construction. Revalidate them and separate shared instances.
    root_type = Iterator if isinstance(workflow, Iterator) else Workflow
    root = root_type.model_validate(workflow.model_dump())

    def place(step: Task | Workflow, copy: Task | Workflow, prefix: str) -> Task | Workflow:
        # Dumping a scheduler retains only the minute-rounded allocation. Keep
        # the original immutable profile for per-task requested-time evidence.
        if isinstance(step.scheduler, SlurmScheduler):
            copy = copy.model_copy(update={"scheduler": step.scheduler})
        address = prefix + step.address_key
        if isinstance(step, (Suite, ParameterSpace)):
            assert isinstance(copy, Workflow)
            step._place(copy, address)
            evidence = selections if isinstance(step, Suite) else parameter_spaces
            if evidence is not None:
                evidence[address] = step._selection
        if isinstance(copy, Workflow):
            copy.tasks[:] = [
                place(original, child, address + "/")
                for original, child in zip(step.children, copy.children, strict=True)
            ]
        return copy

    if needs_placement:
        placed = place(workflow, root, "")
        assert isinstance(placed, Workflow)
        return placed
    return root


def _shared_contract(task: Task, address: str) -> list[Path]:
    """A task sharing a directory must have a fixed, independent write set."""
    if task.retry or task.restart or task.checkpoints or task.archive_from:
        raise ValueError(
            f"{address}: shared directories cannot use retry, restart, checkpoints or archive_from"
        )
    if any(item.glob or (isinstance(item, Input) and item.mode == "link") for item in task.inputs):
        raise ValueError(f"{address}: shared directories require fixed, copied inputs")
    return [item.destination for item in task.inputs] + [item.path for item in task.outputs]


def resolve(workflow: Workflow, *, check_producers: bool = True) -> dict[str, Task | Workflow]:
    """Index occurrences in preorder, resolving directories and scheduler inheritance.

    Reusable definitions stay untouched. Source paths are relative to the producer
    for internal inputs and absolute for external inputs.
    """
    if isinstance(workflow, Iterator) and check_producers:
        raise ValueError("Iterator must be a child of a root Workflow")
    root = _definition(workflow)
    steps: dict[str, Task | Workflow] = {}
    shared: dict[str, list[Path]] = {}

    implicit: list[str] = []

    def visit(
        node: Task | Workflow, prefix: str, base: Path, inherited: Scheduler | None
    ) -> Task | Workflow:
        key = node.address_key
        address = prefix + key
        directory = base / (node.path or key)
        if isinstance(node, Task) and node.share_with is not None:
            owner = steps.get(node.share_with)
            parent = steps[prefix[:-1]]
            if (
                not isinstance(parent, Workflow)
                or parent.mode != "serial"
                or not isinstance(owner, Task)
                or node.share_with.rpartition("/")[0] != prefix[:-1]
                or owner.share_with is not None
            ):
                raise ValueError(f"{address}: share_with requires an earlier serial sibling owner")
            if node.path is not None:
                raise ValueError(f"{address}: cannot specify both path and share_with")
            assert owner.path is not None
            directory = owner.path
            if node.share_with not in shared:
                shared[node.share_with] = _shared_contract(owner, node.share_with)
            shared[node.share_with].extend(_shared_contract(node, address))
        scheduler = node.scheduler or inherited
        if isinstance(node, Task) and scheduler is None:
            implicit.append(address)
        occurrence = node.model_copy(
            update={"key": key, "path": directory, "scheduler": scheduler or BashScheduler()}
        )
        if isinstance(occurrence, Task):
            if (occurrence.result or occurrence.restart) and root.result_store is None:
                raise ValueError(f"{address}: configure result_store on the root workflow")
            try:
                occurrence.timeout_seconds()
                if occurrence.retry:
                    retry_task(occurrence, occurrence.retry)
            except ValueError as exc:
                raise ValueError(f"{address}: {exc}") from exc
        steps[address] = occurrence
        if isinstance(occurrence, Workflow):
            occurrence.tasks[:] = [
                visit(child, address + "/", directory, scheduler) for child in occurrence.tasks
            ]
        return occurrence

    visit(root, "", Path(), None)
    for paths in shared.values():
        _disjoint(paths)
    iterators = {a: step for a, step in steps.items() if isinstance(step, Iterator)}
    from .iteration import expand
    from .strategies import Candidate

    placed = steps.copy()
    for address, search in iterators.items():
        seed = Candidate(id=1, parameters={search.strategy.parameter: search.strategy.lower})
        placed.update(expand(address, search, seed, root))
    if (
        root.mediation
        and check_producers
        and not any(
            isinstance(step, Task) and isinstance(step.scheduler, SlurmScheduler)
            for step in placed.values()
        )
    ):
        raise ValueError("Slurm mediation requires at least one Slurm task")
    if implicit and any(
        isinstance(s, Task) and isinstance(s.scheduler, SlurmScheduler) for s in placed.values()
    ):
        raise ValueError(
            "Slurm workflows require an explicit BashScheduler for local tasks to avoid "
            f"accidental execution on the login node: {', '.join(implicit)}"
        )
    if check_producers:
        _check_dependencies(steps)
    return steps


def warnings_for(workflow: Workflow) -> list[str]:
    """Report conflicting workflow settings."""
    warnings = []
    for address, step in resolve(workflow).items():
        if not isinstance(step, Workflow):
            continue
        if step.failure == "stop" and step.success != "all":
            warnings.append(f"{address}: stop on failure overrides success={step.success}")
        if step.mode == "serial" and step.max_parallel and step.max_parallel > 1:
            warnings.append(f"{address}: serial groups ignore max_parallel={step.max_parallel}")
    return warnings
