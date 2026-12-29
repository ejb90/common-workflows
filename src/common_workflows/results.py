"""Portable simulation result manifests and a local, write-once object store."""

import errno
import hashlib
import re
import stat
import sys
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import Annotated, Literal, Protocol, Self

from pydantic import BaseModel, ConfigDict, Field, model_validator

from .files import _copy, _fingerprint, _within
from .models import Key, RelativePath, _disjoint, _relative

_ID = r"^[0-9a-f]{32}$"
ResultId = Annotated[str, Field(pattern=_ID)]


class Artifact(BaseModel):
    """One file or directory, addressed relative to the task workspace."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    path: RelativePath
    sha256: str = Field(pattern=r"^[0-9a-f]{64}$")
    kind: Literal["file", "directory"]
    size_bytes: int = Field(ge=0)

    @property
    def fingerprint(self) -> str:
        """Return the evidence format used by the workflow file checks."""
        return ("directory:" if self.kind == "directory" else "") + self.sha256


class SimulationResult(BaseModel):
    """A location-independent inventory of one verified simulation attempt."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    version: Literal[1] = 1
    id: ResultId
    name: str = Field(min_length=1)
    run_id: str = Field(min_length=1)
    address: str = Field(min_length=1)
    attempt: str = Field(min_length=1)
    parent_id: ResultId | None = None
    metadata: dict[str, str] = Field(default_factory=dict)
    inputs: dict[str, Artifact] = Field(default_factory=dict)
    artifacts: dict[Key, Artifact] = Field(default_factory=dict)

    @model_validator(mode="after")
    def _inventory(self) -> Self:
        if self.id == self.parent_id:
            raise ValueError("A result cannot be its own parent")
        if any(key != str(item.path) for key, item in self.inputs.items()):
            raise ValueError("Result input keys must match destination paths")
        _disjoint([item.path for item in (*self.inputs.values(), *self.artifacts.values())])
        return self


class ResultStore(Protocol):
    """Backends keep result identity independent of location and transport."""

    def publish(self, manifest: SimulationResult, inputs: Path, outputs: Path) -> SimulationResult:
        """Commit a complete, verified result or return an identical existing result."""
        ...

    def get(self, result_id: str) -> SimulationResult:
        """Read and validate the manifest."""
        ...

    def verify(self, result_id: str) -> SimulationResult:
        """Check the manifest and all referenced content."""
        ...

    def verify_selected(self, result_id: str, *, inputs: list[str], artifacts: list[str]) -> None:
        """Verify a restart selection without creating workspace files."""
        ...

    def materialize(
        self, result_id: str, destination: Path, *, inputs: list[str], artifacts: list[str]
    ) -> None:
        """Stage independent verified copies of selected entries."""
        ...


def _check_root(path: Path) -> None:
    """Reject redirected trees, allowing the standard macOS system aliases."""
    for parent in path.absolute().parents:
        if parent.is_symlink():
            if sys.platform == "darwin" and parent in {Path("/tmp"), Path("/var")}:
                if parent.resolve() == Path("/private") / parent.name:
                    continue
            raise ValueError(f"Unexpected symbolic link: {parent}")


def _size(path: Path) -> int:
    info = path.lstat()
    if stat.S_ISREG(info.st_mode):
        return info.st_size
    if stat.S_ISDIR(info.st_mode):
        return sum(_size(child) for child in path.iterdir())
    raise ValueError(f"Expected regular file or directory: {path}")


def artifact(root: Path, path: Path, expected: str) -> Artifact:
    """Bind a workspace-relative path to previously recorded file evidence."""
    _check_root(root)
    source = _within(root, _relative(path))
    return Artifact(
        path=path,
        kind="directory" if expected.startswith("directory:") else "file",
        sha256=expected.removeprefix("directory:"),
        size_bytes=_size(source),
    )


def _checked(root: Path, item: Artifact) -> Path:
    source = _within(root, item.path)
    if _fingerprint(source) != item.fingerprint or _size(source) != item.size_bytes:
        raise ValueError(f"Result checksum mismatch: {source}")
    return source


def _transfer(source: Path, destination: Path, item: Artifact) -> None:
    original = _checked(source, item)
    _copy(original, _within(destination, item.path))
    _checked(destination, item)


def _read(root: Path, name: str) -> bytes:
    path = _within(root, Path(name))
    if not stat.S_ISREG(path.lstat().st_mode):
        raise ValueError(f"Expected regular file: {path}")
    return path.read_bytes()


class LocalResultStore:
    """Publish verified copies by renaming a private directory on the same filesystem."""

    def __init__(self, root: Path) -> None:
        self.root = Path(root).absolute()

    def _object(self, result_id: str) -> Path:
        if not re.fullmatch(_ID, result_id):
            raise ValueError(f"Invalid result ID: {result_id!r}")
        _check_root(self.root)
        return _within(self.root, Path("objects") / result_id)

    def get(self, result_id: str) -> SimulationResult:
        obj = self._object(result_id)
        data = _read(obj, "manifest.json")
        if hashlib.sha256(data).hexdigest().encode() != _read(obj, "manifest.sha256"):
            raise ValueError(f"Result manifest checksum mismatch: {result_id}")
        manifest = SimulationResult.model_validate_json(data)
        if manifest.id != result_id:
            raise ValueError(f"Result manifest ID mismatch: {result_id}")
        return manifest

    def verify(self, result_id: str) -> SimulationResult:
        manifest = self.get(result_id)
        obj = self._object(result_id)
        for item in manifest.inputs.values():
            _checked(obj / "inputs", item)
        for item in manifest.artifacts.values():
            _checked(obj / "artifacts", item)
        return manifest

    def publish(self, manifest: SimulationResult, inputs: Path, outputs: Path) -> SimulationResult:
        # Take a validated snapshot even if a caller has mutated a nested mapping.
        data = manifest.model_dump_json(indent=2).encode()
        manifest = SimulationResult.model_validate_json(data)
        obj = self._object(manifest.id)
        _check_root(inputs)
        _check_root(outputs)

        def existing() -> SimulationResult:
            if self.get(manifest.id) != manifest:
                raise ValueError(f"Conflicting result manifest: {manifest.id}")
            for item in manifest.inputs.values():
                _checked(inputs, item)
            for item in manifest.artifacts.values():
                _checked(outputs, item)
            return self.verify(manifest.id)

        if obj.exists():
            return existing()
        obj.parent.mkdir(parents=True, exist_ok=True)
        with TemporaryDirectory(dir=obj.parent, prefix=f".{manifest.id}-") as staging:
            tmp = Path(staging)
            for item in manifest.inputs.values():
                _transfer(inputs, tmp / "inputs", item)
            for item in manifest.artifacts.values():
                _transfer(outputs, tmp / "artifacts", item)
            (tmp / "manifest.json").write_bytes(data)
            (tmp / "manifest.sha256").write_text(hashlib.sha256(data).hexdigest())
            try:
                self._object(manifest.id)  # Recheck the mount after copying.
                tmp.rename(obj)
            except OSError as exc:
                if exc.errno not in {errno.EEXIST, errno.ENOTEMPTY}:
                    raise
                # Another publisher committed while our private copies were in flight.
                return existing()
        return manifest

    def _selection(
        self, result_id: str, inputs: list[str], artifacts: list[str]
    ) -> list[tuple[Path, Artifact]]:
        manifest = self.get(result_id)
        obj = self._object(result_id)
        try:
            selected = [(obj / "inputs", manifest.inputs[name]) for name in inputs]
            selected.extend((obj / "artifacts", manifest.artifacts[name]) for name in artifacts)
        except KeyError as exc:
            raise ValueError(f"Unknown result entry {exc} in {result_id}") from exc
        _disjoint([item.path for _, item in selected])
        return selected

    def verify_selected(self, result_id: str, *, inputs: list[str], artifacts: list[str]) -> None:
        for source, item in self._selection(result_id, inputs, artifacts):
            _checked(source, item)

    def materialize(
        self, result_id: str, destination: Path, *, inputs: list[str], artifacts: list[str]
    ) -> None:
        selected = self._selection(result_id, inputs, artifacts)
        _check_root(destination)
        objects = self._object(result_id).parent.resolve()
        for _, item in selected:
            target = _within(destination, item.path)
            if target.resolve().is_relative_to(objects):
                raise ValueError(f"Cannot stage into the result store: {target}")
            if target.exists():
                raise FileExistsError(f"Restart destination already exists: {target}")
        for source, item in selected:
            _transfer(source, destination, item)


class SharedResultStore(LocalResultStore):
    """Same-user shared filesystem with an independently provisioned identity marker."""

    def __init__(self, root: Path, identity: str) -> None:
        super().__init__(root)
        if not re.fullmatch(r"[A-Za-z0-9_.-]{1,128}", identity) or ".." in self.root.parts:
            raise ValueError("Invalid shared store identity or root")
        self.identity = identity

    def _object(self, result_id: str) -> Path:
        obj = super()._object(result_id)
        try:
            marker = _read(self.root, ".store-id")
        except OSError as exc:
            raise ValueError("Shared store identity marker unavailable") from exc
        if marker not in (self.identity.encode(), self.identity.encode() + b"\n"):
            raise ValueError("Shared store identity mismatch")
        return obj

    def publish(self, manifest: SimulationResult, inputs: Path, outputs: Path) -> SimulationResult:
        published = super().publish(manifest, inputs, outputs)
        return self.verify(published.id)
