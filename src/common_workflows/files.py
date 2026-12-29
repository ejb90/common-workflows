"""File contracts for local runs and restart evidence."""

import hashlib
import logging
import operator
import os
import shutil
import stat
from collections.abc import Iterator
from fnmatch import fnmatchcase
from pathlib import Path
from typing import Any, BinaryIO

from .models import (
    _SOURCE_ADDRESS,
    _SOURCE_PATH,
    Input,
    Output,
    Task,
    Workflow,
    _disjoint,
    _has_wildcard,
)
from .models import Iterator as IteratorStep

type Steps = dict[str, Task | Workflow]
type StagedInput = tuple[Input, Path, Path]
_CHUNK_SIZE = 64 * 1024
_MTIME_OPERATORS = {
    "lt": operator.lt,
    "le": operator.le,
    "eq": operator.eq,
    "ge": operator.ge,
    "gt": operator.gt,
}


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


def _external_source(
    item: Input, address: str, step: Task | Workflow
) -> tuple[Path, tuple[str, ...]]:
    if not item.glob and not item.source_template:
        return item.source, ()
    assert step.path is not None
    substitutions = {_SOURCE_PATH: step.path.parts, _SOURCE_ADDRESS: Path(address).parts}
    prefix: list[str] = []
    for index, part in enumerate(item.source.parts):
        if item.glob and _has_wildcard(part):
            return Path(*prefix), item.source.parts[index:]
        if item.source_template and part in substitutions:
            prefix.extend(substitutions[part])
        else:
            prefix.append(part)
    return Path(*prefix), ()


def _glob(root: Path, pattern: tuple[str, ...]) -> list[Path]:
    """Expand from the literal prefix without walking through wildcard-selected links."""
    root = root.resolve(strict=True)
    matches: set[Path] = set()
    visited: set[tuple[Path, int]] = set()
    pending = [(root, 0)]
    while pending:
        path, index = pending.pop()
        if (path, index) in visited:
            continue
        visited.add((path, index))
        if index == len(pattern):
            if path != root:
                matches.add(path)
            continue
        if path.is_symlink() or not path.is_dir():
            continue
        component = pattern[index]
        if component == "**":
            pending.append((path, index + 1))
            pending.extend(
                (child, index) for child in path.iterdir() if not child.name.startswith(".")
            )
        else:
            pending.extend(
                (child, index + 1)
                for child in path.iterdir()
                if (component.startswith(".") or not child.name.startswith("."))
                and fnmatchcase(child.name, component)
            )
    return sorted(matches)


def _inputs(
    address: str, steps: Steps, workspace: Path, checks: list[dict[str, Any]] | None = None
) -> list[StagedInput]:
    step = steps[address]
    mapped: list[StagedInput] = []
    for item in step.inputs:
        if not isinstance(item, Input):
            continue
        try:
            if item.producer is not None:
                producer = _directory(steps[item.producer], workspace)
                mapped.append((item, _within(producer, item.source), item.destination))
                continue
            source, pattern = _external_source(item, address, step)
            if pattern:
                matches = _glob(source, pattern)
                if not matches:
                    raise ValueError(f"Input glob matched no paths: {source.joinpath(*pattern)}")
                mapped.extend((item, source, item.destination / source.name) for source in matches)
            else:
                mapped.append((item, source.resolve(strict=True), item.destination))
        except (OSError, ValueError):
            if checks is not None:
                checks.append(
                    {
                        "path": str(item.destination),
                        "mode": item.mode,
                        "producer": item.producer,
                        "status": "failed",
                        "reason": "input_unavailable",
                    }
                )
            raise
    destinations = [destination for _, _, destination in mapped]
    destinations.extend(item.destination for item in step.inputs if not isinstance(item, Input))
    if isinstance(step, IteratorStep) and any(p.parts[0].startswith("eval-") for p in destinations):
        raise ValueError("Input conflicts with a generated evaluation directory")
    _disjoint(destinations + [output.path for output in step.outputs])
    if step.children:
        directory = _directory(step, workspace)
        children = [
            _directory(child, workspace).relative_to(directory)
            for child in step.children
            if not isinstance(child, Task) or child.share_with is None
        ]
        _disjoint(destinations + children)
    return mapped


def _fingerprint(path: Path, inventory: dict[Path, str] | None = None) -> str:
    """Hash files and directory trees without reading devices or following links."""
    mode = path.lstat().st_mode
    if stat.S_ISREG(mode):
        with path.open("rb") as stream:
            fingerprint = hashlib.file_digest(stream, "sha256").hexdigest()
    elif stat.S_ISDIR(mode):
        digest = hashlib.sha256()
        for child in sorted(path.iterdir()):
            digest.update(os.fsencode(child.name) + b"\0")
            digest.update(_fingerprint(child, inventory).encode("ascii"))
        fingerprint = "directory:" + digest.hexdigest()
    else:
        raise ValueError(f"Expected regular file or directory, got {stat.filemode(mode)}: {path}")
    if inventory is not None:
        inventory[path] = fingerprint
    return fingerprint


def check_inputs(address: str, steps: Steps, workspace: Path) -> dict[str, str]:
    """Recompute source evidence without creating directories or staging files."""
    return {
        str(destination): _fingerprint(source)
        for _, source, destination in _inputs(address, steps, workspace)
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


def _copy_settings(item: Input, target: Path) -> None:
    if item.owner is not None or item.group is not None:
        import grp
        import pwd

        uid = pwd.getpwnam(item.owner).pw_uid if isinstance(item.owner, str) else item.owner
        gid = grp.getgrnam(item.group).gr_gid if isinstance(item.group, str) else item.group
        os.chown(
            target,
            uid if uid is not None else -1,
            gid if gid is not None else -1,
            follow_symlinks=False,
        )
    if item.permissions is not None:
        assert isinstance(item.permissions, int)
        os.chmod(target, item.permissions, follow_symlinks=False)


def stage(
    address: str, steps: Steps, workspace: Path, checks: list[dict[str, Any]] | None = None
) -> dict[str, str]:
    """Prepare the working directory. Linked inputs are read-only by convention."""
    directory = _directory(steps[address], workspace)
    step = steps[address]
    if isinstance(step, Task) and step.share_with is not None:
        if not directory.is_dir():
            raise ValueError(f"Missing shared directory: {directory}")
        for output in step.outputs:
            if _within(directory, output.path).exists():
                raise ValueError(f"Shared output already exists: {output.path}")
    directory.mkdir(parents=True, exist_ok=True)
    inputs = _inputs(address, steps, workspace, checks)
    evidence = {}
    for item, source, destination in inputs:
        check: dict[str, Any] = {
            "path": str(destination),
            "mode": item.mode,
            "producer": item.producer,
            "status": "failed",
        }
        if checks is not None:
            checks.append(check)
        logging.getLogger(__name__).debug("Stage %s input %s (%s)", address, destination, item.mode)
        target = _within(directory, destination)
        info = source.lstat()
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
            check["reason"] = "input_metadata_failed"
            try:
                _copy_settings(item, target)
            except (KeyError, OSError, NotImplementedError) as exc:
                raise ValueError(f"Cannot apply input settings to {target}: {exc}") from exc
        check.update(status="passed", reason=None, sha256=digest.removeprefix("directory:"))
        evidence[str(destination)] = digest
    return evidence


def _chunks(stream: BinaryIO, reverse: bool, tail_bytes: int | None) -> Iterator[bytes]:
    if reverse:
        end = stream.seek(0, os.SEEK_END)
        start = 0 if tail_bytes is None else max(0, end - tail_bytes)
        while end > start:
            offset = max(start, end - _CHUNK_SIZE)
            stream.seek(offset)
            yield stream.read(end - offset)
            end = offset
    else:
        while chunk := stream.read(_CHUNK_SIZE):
            yield chunk


def _match_text(path: Path, output: Output, strings: list[str]) -> list[int]:
    """Search UTF-8 bytes across chunk boundaries in either direction."""
    pending = {index: text.encode() for index, text in enumerate(strings) if text}
    found = set(range(len(strings))) - pending.keys()
    if not pending or (found and output.contains_rule == "any"):
        return sorted(found)
    overlap = max(map(len, pending.values())) - 1
    reverse = output.search_from_end or output.tail_bytes is not None
    edge = b""
    with path.open("rb") as stream:
        for chunk in _chunks(stream, reverse, output.tail_bytes):
            data = chunk + edge if reverse else edge + chunk
            matched = {index for index, needle in pending.items() if needle in data}
            found.update(matched)
            for index in matched:
                del pending[index]
            if not pending or (found and output.contains_rule == "any"):
                break
            edge = data[:overlap] if reverse else data[max(0, len(data) - overlap) :]
    return sorted(found)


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
            "maximum_bytes": output.max_size,
            "exact_bytes": output.exact_size,
            "fresh_since_ns": started_ns if output.fresh else None,
            "requires_text": output.contains is not None,
            "reason": "output_unavailable",
        }
        if output.mtime is not None:
            check.update(
                mtime_operator=output.mtime.operator, expected_mtime_ns=output.mtime.timestamp_ns
            )
        strings = [output.contains] if isinstance(output.contains, str) else output.contains
        if strings is not None:
            check.update(
                text_rule=output.contains_rule,
                text_count=len(strings),
                tail_bytes=output.tail_bytes,
                search_from_end=output.search_from_end or output.tail_bytes is not None,
            )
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
        if output.mtime is not None:
            comparison = output.mtime
            if not _MTIME_OPERATORS[comparison.operator](info.st_mtime_ns, comparison.timestamp_ns):
                check["reason"] = "mtime_mismatch"
                raise ValueError(
                    f"{path}: expected mtime {comparison.operator} {comparison.timestamp_ns} ns, "
                    f"got {info.st_mtime_ns} ns"
                )
        if output.min_size is not None and (not is_file or info.st_size < output.min_size):
            check["reason"] = "output_too_small"
            raise ValueError(
                f"{path}: expected file of at least {output.min_size} bytes, got {info.st_size}"
            )
        if output.max_size is not None and (not is_file or info.st_size > output.max_size):
            check["reason"] = "output_too_large"
            raise ValueError(
                f"{path}: expected file of at most {output.max_size} bytes, got {info.st_size}"
            )
        if output.exact_size is not None and (not is_file or info.st_size != output.exact_size):
            check["reason"] = "wrong_output_size"
            raise ValueError(
                f"{path}: expected file of exactly {output.exact_size} bytes, got {info.st_size}"
            )
        if strings is not None:
            check["reason"] = "missing_text"
            matched = _match_text(path, output, strings) if is_file else []
            check["matched_text_indices"] = matched
            required = 1 if output.contains_rule == "any" else len(strings)
            if len(matched) < required:
                raise ValueError(
                    f"{path}: missing text ({output.contains_rule} of {output.contains!r})"
                )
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
