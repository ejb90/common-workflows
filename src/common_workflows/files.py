"""File contracts for local runs and restart evidence."""

import hashlib
import logging
import os
import shutil
import stat
from pathlib import Path
from typing import Any

from .models import Input, Task, Workflow

type Steps = dict[str, Task | Workflow]


def _within(workspace: Path, relative: Path) -> Path:
    """Never follow links in a workspace path, including dangling links."""
    if relative.is_absolute() or ".." in relative.parts:
        raise ValueError(f"Path escapes workspace: {relative}")
    if workspace.is_symlink():
        raise ValueError(f"Unexpected symbolic link: {workspace}")
    path = workspace
    for part in relative.parts:
        path /= part
        if path.is_symlink():
            raise ValueError(f"Unexpected symbolic link: {path}")
    return path


def _directory(step: Task | Workflow, workspace: Path) -> Path:
    if step.path is None:
        raise ValueError(f"Unresolved step: {step.name}")
    return _within(workspace, step.path)


def _source(item: Input, steps: Steps, workspace: Path) -> Path:
    if item.producer is None:
        return item.source.resolve(strict=True)
    producer = _directory(steps[item.producer], workspace)
    return _within(producer, item.source)


def _fingerprint(path: Path) -> str:
    """Hash files and directory trees without reading devices or following links."""
    mode = path.lstat().st_mode
    if stat.S_ISREG(mode):
        with path.open("rb") as stream:
            return hashlib.file_digest(stream, "sha256").hexdigest()
    if not stat.S_ISDIR(mode):
        raise ValueError(f"Expected regular file or directory, got {stat.filemode(mode)}: {path}")
    digest = hashlib.sha256()
    for child in sorted(path.iterdir()):
        digest.update(os.fsencode(child.name) + b"\0")
        digest.update(_fingerprint(child).encode("ascii"))
    return "directory:" + digest.hexdigest()


def check_inputs(address: str, steps: Steps, workspace: Path) -> dict[str, str]:
    """Recompute source evidence without creating directories or staging files."""
    return {
        str(item.destination): _fingerprint(_source(item, steps, workspace))
        for item in steps[address].inputs
    }


def _copy(source: Path, target: Path) -> None:
    if source.is_dir() and target.resolve().is_relative_to(source.resolve()):
        raise ValueError(f"Cannot copy {source} into itself at {target}")
    target.parent.mkdir(parents=True, exist_ok=True)
    if source.is_dir():
        shutil.copytree(source, target, symlinks=True)
    else:
        with source.open("rb") as src, target.open("xb") as dest:
            shutil.copyfileobj(src, dest)
        shutil.copystat(source, target)


def stage(
    address: str, steps: Steps, workspace: Path, checks: list[dict[str, Any]] | None = None
) -> dict[str, str]:
    """Prepare the working directory. Linked inputs are read-only by convention."""
    step = steps[address]
    directory = _directory(step, workspace)
    directory.mkdir(parents=True, exist_ok=True)
    evidence = {}
    for item in step.inputs:
        check: dict[str, Any] = {
            "path": str(item.destination),
            "mode": item.mode,
            "producer": item.producer,
            "status": "failed",
        }
        if checks is not None:
            checks.append(check)
        logging.getLogger(__name__).debug(
            "Stage %s input %s (%s)", address, item.destination, item.mode
        )
        source = _source(item, steps, workspace)
        target = _within(directory, item.destination)
        info = source.stat()
        check.update(
            size_bytes=info.st_size,
            mtime_ns=info.st_mtime_ns,
            kind="file" if stat.S_ISREG(info.st_mode) else "directory",
        )
        digest = _fingerprint(source)
        if item.mode == "link":
            if source.is_dir() and target.resolve().is_relative_to(source.resolve()):
                raise ValueError(f"Cannot link {source} into itself at {target}")
            target.parent.mkdir(parents=True, exist_ok=True)
            target.symlink_to(source.absolute(), target_is_directory=source.is_dir())
        else:
            _copy(source, target)
            if _fingerprint(target) != digest:
                raise ValueError(f"Input changed while staging: {source}")
        check.update(status="passed", sha256=digest.removeprefix("directory:"))
        evidence[str(item.destination)] = digest
    return evidence


def _contains(path: Path, text: str) -> bool:
    """Search UTF-8 bytes in bounded memory, including matches across reads."""
    needle = text.encode()
    if not needle:
        return True
    tail = b""
    with path.open("rb") as stream:
        while chunk := stream.read(max(65536, len(needle))):
            data = tail + chunk
            if needle in data:
                return True
            tail = data[len(data) - len(needle) + 1 :]
    return False


def verify(
    step: Task | Workflow,
    workspace: Path,
    started_ns: int,
    checks: list[dict[str, Any]] | None = None,
) -> dict[str, str]:
    """Validate all declared outputs and return evidence for later reuse."""
    directory = _directory(step, workspace)
    evidence = {}
    for output in step.outputs:
        check: dict[str, Any] = {
            "path": str(output.path),
            "status": "failed",
            "expected_kind": output.kind,
            "minimum_bytes": output.min_size,
            "fresh_since_ns": started_ns if output.fresh else None,
            "requires_text": output.contains is not None,
            "reason": "output_unavailable",
        }
        if checks is not None:
            checks.append(check)
        logging.getLogger(__name__).debug("Verify %s output %s", step.path, output.path)
        path = _within(directory, output.path)
        info = path.lstat()
        is_file = stat.S_ISREG(info.st_mode)
        check.update(
            size_bytes=info.st_size,
            mtime_ns=info.st_mtime_ns,
            kind="file" if is_file else "directory" if stat.S_ISDIR(info.st_mode) else "special",
        )
        if (output.kind == "file" and not is_file) or (
            output.kind == "directory" and not stat.S_ISDIR(info.st_mode)
        ):
            check["reason"] = "wrong_type"
            raise ValueError(f"{path}: expected {output.kind}, got {stat.filemode(info.st_mode)}")
        if output.fresh and info.st_mtime_ns < started_ns:
            check["reason"] = "stale_output"
            raise ValueError(f"{path}: stale mtime {info.st_mtime_ns} before {started_ns}")
        if output.min_size is not None and (not is_file or info.st_size < output.min_size):
            check["reason"] = "output_too_small"
            raise ValueError(
                f"{path}: expected file of at least {output.min_size} bytes, got {info.st_size}"
            )
        if output.contains is not None and (not is_file or not _contains(path, output.contains)):
            check["reason"] = "missing_text"
            raise ValueError(f"{path}: missing text {output.contains!r}")
        check["reason"] = "invalid_artifact"
        evidence[str(output.path)] = _fingerprint(path)
        check.update(
            status="passed",
            reason=None,
            sha256=evidence[str(output.path)].removeprefix("directory:"),
        )
    return evidence


def copy_reused(step: Task | Workflow, old: Path, new: Path) -> None:
    """Restore declared artifacts into a fork without mutating the original run."""
    source = _directory(step, old)
    target = _directory(step, new)
    target.mkdir(parents=True, exist_ok=True)
    for output in step.outputs:
        original = _within(source, output.path)
        restored = _within(target, output.path)
        expected = _fingerprint(original)
        # Workflow and child contracts may reference the same artifact.
        if not restored.exists():
            _copy(original, restored)
        if _fingerprint(restored) != expected:
            raise ValueError(f"Conflicting or changed artifact: {restored}")
