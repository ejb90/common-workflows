"""Publish immutable, independently verified copies of step outputs or result artifacts."""

import gzip
import hashlib
import json
import os
import shutil
import stat
import sys
import tarfile
import zlib
from collections.abc import Sequence
from ctypes import CDLL, c_char_p, c_int, c_uint, get_errno
from fnmatch import fnmatchcase
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import Literal, cast

from .files import _copy, _fingerprint, _within
from .models import Archive, ArchiveMetadata, _disjoint, _key, _relative
from .results import LocalResultStore, _check_root, _checked


def _verify(directory: Path, selected: dict[Path, str]) -> None:
    _check_root(directory)
    for path, digest in selected.items():
        if _fingerprint(_within(directory, path)) != digest:
            raise ValueError(f"Archive checksum mismatch: {directory / path}")


def _validate(root: Path, manifest: bytes, selected: dict[Path, str]) -> None:
    """Reject extra entries as well as missing, redirected or altered data."""
    _check_root(root)
    inventory = _within(root, Path("manifest.json"))
    if (
        not inventory.is_file()
        or inventory.read_bytes() != manifest
        or {p.name for p in root.iterdir()} != {"manifest.json", "files"}
    ):
        raise ValueError(f"Conflicting archive: {root}")
    files = _within(root, Path("files"))
    _verify(files, selected)
    # Directory output digests already cover their complete contents.
    for parent, expected in _parents(selected).items():
        if {p.name for p in (files / parent).iterdir()} != expected:
            raise ValueError(f"Unexpected archive contents: {files / parent}")


def _parents(selected: dict[Path, str]) -> dict[Path, set[str]]:
    parents: dict[Path, set[str]] = {}
    for path in selected:
        while path.parts:
            parents.setdefault(path.parent, set()).add(path.name)
            path = path.parent
    return parents


def _step_archive(
    archive: Archive,
    outputs: dict[str, str],
    directory: Path | None,
    *,
    run_id: str,
    address: str,
    attempt: str,
) -> tuple[Path, dict[Path, str], dict[str, object]]:
    relative = (
        Path(_key(run_id)) / _relative(Path(address)) / _key(attempt) / archive.container_name
    )
    paths = archive.outputs if archive.outputs is not None else [Path(name) for name in outputs]
    if not paths or any(str(path) not in outputs for path in paths):
        raise ValueError("Archive requires verified outputs")
    _disjoint(paths)
    selected = {_relative(path): outputs[str(path)] for path in paths}
    if archive.include or archive.exclude:
        if directory is None:
            raise ValueError("Filtered archive requires the verified source workspace")
        selected = _filter_outputs(archive, directory, selected)
    return (
        _within(archive.destination, relative),
        selected,
        {"run_id": run_id, "address": address, "attempt": attempt, "name": archive.name},
    )


def _matches(path: Path, pattern: Path) -> bool:
    """Match a relative path, inheriting a directory match for its descendants."""
    positions = {0}
    for part in path.parts:
        next_positions: set[int] = set()
        for position in positions:
            while position < len(pattern.parts) and pattern.parts[position] == "**":
                next_positions.add(position)
                position += 1
            if position == len(pattern.parts):
                return True
            if fnmatchcase(part, pattern.parts[position]):
                next_positions.add(position + 1)
        positions = next_positions
    return any(all(part == "**" for part in pattern.parts[i:]) for i in positions)


def _filter_outputs(archive: Archive, directory: Path, roots: dict[Path, str]) -> dict[Path, str]:
    inventory: dict[Path, str] = {}
    for path, digest in roots.items():
        source = _within(directory, path)
        if _fingerprint(source, inventory) != digest:
            raise ValueError(f"Archive checksum mismatch: {source}")

    # Parent directories are created by copying their selected entries.
    parents = {path.parent for path in inventory}
    selected = {}
    for source, digest in inventory.items():
        if source in parents:
            continue
        path = source.relative_to(directory)
        if any(_matches(path, pattern) for pattern in archive.exclude):
            continue
        if not archive.include or any(_matches(path, pattern) for pattern in archive.include):
            selected[path] = digest
    if not selected:
        raise ValueError(f"Archive {archive.name} filters selected no verified outputs")
    return selected


def publish(
    archive: Archive,
    directory: Path,
    outputs: dict[str, str],
    *,
    run_id: str,
    address: str,
    attempt: str,
) -> Path:
    """Publish by same-filesystem rename. Replays must match the original inventory."""
    target, selected, provenance = _step_archive(
        archive, outputs, directory, run_id=run_id, address=address, attempt=attempt
    )
    return _publish(target, directory, selected, provenance, archive)


def verified_location(
    archive: Archive,
    outputs: dict[str, str],
    *,
    run_id: str,
    address: str,
    attempt: str,
    directory: Path | None = None,
) -> Path:
    """Check the worker's inventory against the expected verified selection."""
    target, selected, provenance = _step_archive(
        archive, outputs, directory, run_id=run_id, address=address, attempt=attempt
    )
    if archive.compression or archive.container or archive.contents:
        _validate_profile(target, _manifest(selected, provenance), selected, archive)
        return target
    _check_root(target)
    inventory = _within(target, Path("manifest.json"))
    if not inventory.is_file() or inventory.read_bytes() != _manifest(selected, provenance):
        raise ValueError(f"Missing or conflicting archive manifest: {target}")
    for path in selected:
        if not _within(target, Path("files") / path).exists():
            raise ValueError(f"Missing archive output: {path}")
    return target


def archive_result(
    result_id: str,
    *,
    result_store: Path,
    destination: Path,
    artifacts: Sequence[str] | None = None,
    name: str = "default",
    compression: Literal["gzip"] | None = None,
    container: ArchiveMetadata | None = None,
    contents: ArchiveMetadata | None = None,
) -> Path:
    """Archive named artifacts from a local result store without accessing the producing run."""
    profile = Archive(
        name=name,
        destination=destination,
        compression=compression,
        container=container,
        contents=contents,
    )
    store = LocalResultStore(result_store)
    manifest = store.get(result_id)
    names = list(manifest.artifacts) if artifacts is None else artifacts
    if isinstance(names, str):
        names = [names]
    if not names:
        raise ValueError("Archive requires at least one result artifact")
    try:
        artifacts_by_name = {key: manifest.artifacts[key] for key in names}
    except KeyError as exc:
        raise ValueError(f"Unknown result artifact {exc} in {result_id}") from exc
    _disjoint([manifest.artifacts[key].path for key in names])
    target = _within(profile.destination, Path(result_id) / profile.container_name)
    _check_root(target)
    root = store.root.resolve()
    archive_path = target.resolve()
    if archive_path.is_relative_to(root) or root.is_relative_to(archive_path):
        raise ValueError("Archive destination overlaps the result store")
    source = store._object(result_id) / "artifacts"
    for item in artifacts_by_name.values():
        _checked(source, item)
    return _publish(
        target,
        source,
        {item.path: item.fingerprint for item in artifacts_by_name.values()},
        {
            "result_id": result_id,
            "run_id": manifest.run_id,
            "address": manifest.address,
            "attempt": manifest.attempt,
            "name": profile.name,
            "artifacts": {key: str(item.path) for key, item in artifacts_by_name.items()},
        },
        profile,
    )


def _manifest(selected: dict[Path, str], provenance: dict[str, object]) -> bytes:
    return (
        json.dumps(
            {
                "version": 1,
                **provenance,
                "outputs": {str(k): v for k, v in selected.items()},
            },
            sort_keys=True,
            indent=2,
        )
        + "\n"
    ).encode()


def _metadata(settings: ArchiveMetadata | None) -> tuple[int | None, int | None, int | None]:
    if settings is None:
        return None, None, None
    import grp
    import pwd

    try:
        uid = (
            pwd.getpwnam(settings.owner).pw_uid
            if isinstance(settings.owner, str)
            else settings.owner
        )
        gid = (
            grp.getgrnam(settings.group).gr_gid
            if isinstance(settings.group, str)
            else settings.group
        )
    except KeyError as exc:
        raise ValueError(f"Unknown archive user or group: {exc}") from exc
    return settings.mode, uid, gid


def _content_metadata(
    settings: ArchiveMetadata | None,
) -> tuple[tuple[int | None, int | None, int | None], tuple[int | None, int | None, int | None]]:
    mode, uid, gid = _metadata(settings)
    directory_mode = settings.directory_mode if settings is not None else None
    return (mode, uid, gid), (directory_mode, uid, gid)


def _check_metadata(
    label: Path,
    actual: tuple[int, int, int],
    expected: tuple[int | None, int | None, int | None],
) -> None:
    if any(
        value is not None and value != observed
        for value, observed in zip(expected, actual, strict=True)
    ):
        raise ValueError(f"Conflicting archive metadata: {label}")


def _file_metadata(path: Path) -> tuple[int, int, int]:
    info = path.lstat()
    return stat.S_IMODE(info.st_mode), info.st_uid, info.st_gid


def _set_metadata(path: Path, settings: tuple[int | None, int | None, int | None]) -> None:
    mode, uid, gid = settings
    if uid is not None or gid is not None:
        os.chown(
            path, -1 if uid is None else uid, -1 if gid is None else gid, follow_symlinks=False
        )
    if mode is not None:
        os.chmod(path, mode, follow_symlinks=False)
    _check_metadata(path, _file_metadata(path), settings)


def _write_tar(path: Path, staged: Path, profile: Archive) -> None:
    file_metadata, dir_metadata = _content_metadata(profile.contents)

    def metadata(member: tarfile.TarInfo) -> tarfile.TarInfo:
        if member.name != "manifest.json":
            mode, uid, gid = dir_metadata if member.isdir() else file_metadata
            if mode is not None:
                member.mode = mode
            if uid is not None:
                member.uid = uid
                member.uname = ""
            if gid is not None:
                member.gid = gid
                member.gname = ""
        return member

    with tarfile.open(path, "x:gz") as archive:
        archive.add(staged / "manifest.json", arcname="manifest.json", filter=metadata)
        archive.add(staged / "files", arcname="files", filter=metadata)


def _validate_tar(path: Path, manifest: bytes, selected: dict[Path, str], profile: Archive) -> None:
    file_metadata, dir_metadata = _content_metadata(profile.contents)
    entries: dict[Path, str | None] = {}
    inventory_seen = False
    if not stat.S_ISREG(path.lstat().st_mode):
        raise ValueError(f"Expected regular compressed archive: {path}")
    try:
        with gzip.open(path, "rb") as compressed:
            with tarfile.open(fileobj=compressed, mode="r:") as archive:
                for member in archive:
                    name = _relative(Path(member.name))
                    if (
                        str(name) != member.name
                        or member.type not in (tarfile.REGTYPE, tarfile.AREGTYPE, tarfile.DIRTYPE)
                        or member.sparse is not None
                        or member.size < 0
                        or (member.isdir() and member.size)
                    ):
                        raise ValueError(f"Unsafe archive member: {member.name}")
                    if name == Path("manifest.json"):
                        if inventory_seen or not member.isfile() or member.size != len(manifest):
                            raise ValueError(f"Conflicting archive manifest: {path}")
                        stream = archive.extractfile(member)
                        assert stream is not None
                        with stream:
                            if stream.read() != manifest:
                                raise ValueError(f"Conflicting archive manifest: {path}")
                        inventory_seen = True
                        continue
                    if not name.is_relative_to("files") or name in entries:
                        raise ValueError(f"Unexpected archive member: {member.name}")
                    _check_metadata(
                        name,
                        (member.mode, member.uid, member.gid),
                        dir_metadata if member.isdir() else file_metadata,
                    )
                    if member.isdir():
                        entries[name] = None
                    else:
                        stream = archive.extractfile(member)
                        assert stream is not None
                        fingerprint = hashlib.sha256()
                        size = 0
                        with stream:
                            while block := stream.read(128 * 1024):
                                fingerprint.update(block)
                                size += len(block)
                        if size != member.size:
                            raise ValueError(f"Truncated archive member: {name}")
                        entries[name] = fingerprint.hexdigest()
                end = archive.offset
            # Read the tar terminator and padding and check the gzip integrity trailer.
            compressed.seek(end)
            trailer_size = 0
            while block := compressed.read(128 * 1024):
                if block.strip(b"\0"):
                    raise ValueError(f"Unexpected data after archive inventory: {path}")
                trailer_size += len(block)
            if trailer_size < 1024 or trailer_size % 512:
                raise ValueError(f"Invalid tar padding: {path}")
    except (tarfile.TarError, EOFError, zlib.error, gzip.BadGzipFile) as exc:
        raise ValueError(f"Invalid compressed archive: {path}") from exc

    files = Path("files")
    if not inventory_seen or files not in entries or entries[files] is not None:
        raise ValueError(f"Missing archive manifest or files directory: {path}")
    children: dict[Path, list[Path]] = {}
    for name in entries:
        if name != files:
            if name.parent not in entries or entries[name.parent] is not None:
                raise ValueError(f"Missing archive directory: {name.parent}")
            children.setdefault(name.parent, []).append(name)

    actual: dict[Path, str] = {}
    for name in sorted(entries, key=lambda name: len(name.parts), reverse=True):
        fingerprint = entries[name]
        if fingerprint is None:
            digest = hashlib.sha256()
            for child in sorted(children.get(name, [])):
                digest.update(os.fsencode(child.name) + b"\0")
                digest.update(actual[child].encode("ascii"))
            fingerprint = "directory:" + digest.hexdigest()
        actual[name] = fingerprint
    for name, digest in selected.items():
        if actual.get(files / name) != digest:
            raise ValueError(f"Archive checksum mismatch: {path}: {name}")
    expected_parents = _parents(selected)
    for folder, names in expected_parents.items():
        if {child.name for child in children.get(files / folder, [])} != names:
            raise ValueError(f"Unexpected archive contents: {path}: {folder}")


def _validate_profile(
    target: Path, manifest: bytes, selected: dict[Path, str], profile: Archive
) -> None:
    _check_root(target)
    if target.is_symlink():
        raise ValueError(f"Unexpected symbolic link: {target}")
    _check_metadata(target, _file_metadata(target), _metadata(profile.container))
    if profile.compression:
        _validate_tar(target, manifest, selected, profile)
    else:
        _validate(target, manifest, selected)
        if profile.contents is not None:
            file_metadata, dir_metadata = _content_metadata(profile.contents)
            files = target / "files"
            _check_metadata(files, _file_metadata(files), dir_metadata)
            for path in files.rglob("*"):
                _check_metadata(
                    path, _file_metadata(path), dir_metadata if path.is_dir() else file_metadata
                )


def _publish(
    target: Path,
    directory: Path,
    selected: dict[Path, str],
    provenance: dict[str, object],
    profile: Archive,
) -> Path:
    _check_root(target)
    source = directory.resolve()
    if target.resolve().is_relative_to(source) or source.is_relative_to(target.resolve()):
        raise ValueError("Archive destination overlaps the source workspace")
    manifest = _manifest(selected, provenance)
    _verify(directory, selected)
    if not target.exists() and not target.is_symlink():
        target.parent.mkdir(parents=True, exist_ok=True)
        with TemporaryDirectory(dir=target.parent) as temporary:
            pending = Path(temporary) / "archive"
            pending.mkdir(mode=0o700)
            for path in selected:
                _copy(_within(directory, path), pending / "files" / path)
            (pending / "manifest.json").write_bytes(manifest)
            _verify(directory, selected)
            if profile.compression:
                packed = Path(temporary) / "archive.tar.gz"
                _write_tar(packed, pending, profile)
                mode, uid, gid = _metadata(profile.container)
                _set_metadata(packed, (0o600 if mode is None else mode, uid, gid))
                _validate_profile(packed, manifest, selected, profile)
                try:
                    os.link(packed, target)
                except FileExistsError:
                    pass
                else:
                    return target
            elif not target.exists() and not target.is_symlink():
                if profile.contents is not None:
                    file_metadata, dir_metadata = _content_metadata(profile.contents)
                    files = pending / "files"
                    for path in sorted(files.rglob("*"), key=lambda item: -len(item.parts)):
                        _set_metadata(path, dir_metadata if path.is_dir() else file_metadata)
                    _set_metadata(files, dir_metadata)
                _set_metadata(pending, _metadata(profile.container))
                _validate_profile(pending, manifest, selected, profile)
                try:
                    pending.rename(target)
                except OSError:
                    if not target.exists():
                        raise
                else:
                    return target
    _validate_profile(target, manifest, selected, profile)
    return target


def inspect_archive(path: Path) -> dict[str, object]:
    """Verify a self-contained archive without consulting its original run."""
    import re

    path = path.absolute()
    _check_root(path)
    if path.is_symlink():
        raise ValueError("Archive cannot be a symbolic link")
    compressed = not path.is_dir()
    if compressed:
        if not path.is_file():
            raise FileNotFoundError(path)
        try:
            with tarfile.open(path, "r:gz") as archive:
                member = archive.getmember("manifest.json")
                if not member.isfile() or member.size > 16 * 1024 * 1024:
                    raise ValueError("Invalid archive manifest")
                stream = archive.extractfile(member)
                assert stream is not None
                manifest = stream.read()
        except (tarfile.TarError, KeyError, EOFError) as exc:
            raise ValueError("Unsupported or corrupt archive") from exc
    else:
        inventory = _within(path, Path("manifest.json"))
        if not inventory.is_file() or inventory.stat().st_size > 16 * 1024 * 1024:
            raise ValueError("Missing or invalid archive manifest")
        manifest = inventory.read_bytes()
    data = json.loads(manifest)
    if not isinstance(data, dict) or data.get("version") != 1:
        raise ValueError("Unsupported archive manifest version")
    outputs = data.get("outputs")
    if not isinstance(outputs, dict) or not outputs:
        raise ValueError("Invalid archive outputs")
    selected = {}
    for name, digest in outputs.items():
        relative = _relative(Path(name))
        if (
            str(relative) != name
            or not isinstance(digest, str)
            or not re.fullmatch(r"(?:directory:)?[0-9a-f]{64}", digest)
        ):
            raise ValueError("Invalid archive path or digest")
        selected[relative] = digest
    _disjoint(list(selected))
    if compressed:
        profile = Archive(name="inspection", destination=path.parent)
        _validate_tar(path, manifest, selected, profile)
    else:
        _validate(path, manifest, selected)
    return {**data, "location": str(path), "format": "gzip" if compressed else "directory"}


def discover_archives(
    root: Path, *, run_id: str | None = None, result_id: str | None = None
) -> list[dict[str, object]]:
    """Find and verify published archives below a destination root."""
    _check_root(root)
    if not root.is_dir() or root.is_symlink():
        raise ValueError(f"Expected archive root directory: {root}")
    directories = {
        path.parent for path in root.rglob("manifest.json") if (path.parent / "files").is_dir()
    }
    candidates = {
        path
        for path in directories
        if not any(path != other and path.is_relative_to(other) for other in directories)
    }
    candidates.update(
        path
        for path in root.rglob("*.tar.gz")
        if not any(path.is_relative_to(directory) for directory in candidates)
    )
    reports: list[dict[str, object]] = []
    for path in sorted(candidates):
        report = inspect_archive(path)
        if run_id is not None and report.get("run_id") != run_id:
            continue
        if result_id is not None and report.get("result_id") != result_id:
            continue
        reports.append(report)
    return reports


def _restore_copy(source: Path, target: Path, metadata: list[tuple[Path, int, int, int]]) -> None:
    """Copy only regular files and directories into a private staging tree."""
    info = source.lstat()
    if stat.S_ISDIR(info.st_mode):
        target.mkdir(mode=0o700, parents=True, exist_ok=True)
        for child in source.iterdir():
            _restore_copy(child, target / child.name, metadata)
    elif stat.S_ISREG(info.st_mode):
        target.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
        with source.open("rb") as stream, target.open("xb") as output:
            shutil.copyfileobj(stream, output)
    else:
        raise ValueError(f"Unsafe archive entry: {source}")
    metadata.append((target, stat.S_IMODE(info.st_mode), info.st_uid, info.st_gid))


def _rename_new_directory(source: Path, destination: Path) -> None:
    """Publish a staged directory atomically without replacing an empty rival."""
    libc = CDLL(None, use_errno=True)
    old, new = os.fsencode(source), os.fsencode(destination)
    if sys.platform == "darwin":
        # sys/stdio.h defines RENAME_EXCL.
        rename = libc.renamex_np
        rename.argtypes = (c_char_p, c_char_p, c_uint)
        result = rename(old, new, 0x00000004)
    elif sys.platform.startswith("linux"):
        # linux/fs.h defines RENAME_NOREPLACE; fcntl.h defines AT_FDCWD.
        rename = libc.renameat2
        rename.argtypes = (c_int, c_char_p, c_int, c_char_p, c_uint)
        result = rename(-100, old, -100, new, 1)
    else:
        raise OSError(f"Atomic no-clobber directory rename is unavailable on {sys.platform}")
    if result:
        error = get_errno()
        raise OSError(error, os.strerror(error), destination)


def restore_archive(
    path: Path,
    destination: Path,
    *,
    paths: Sequence[Path | str] = (),
    dry_run: bool = False,
    restore_metadata: bool = False,
) -> dict[str, object]:
    """Verify an archive, stage selected outputs and publish an absent destination."""
    report = inspect_archive(path)
    inventory = {
        Path(name): digest for name, digest in cast(dict[str, str], report["outputs"]).items()
    }
    requested = [_relative(Path(item)) for item in paths]
    if requested:
        missing = [
            item
            for item in requested
            if not any(
                key == item or key.is_relative_to(item) or item.is_relative_to(key)
                for key in inventory
            )
        ]
        if missing:
            raise ValueError(f"Paths absent from archive: {', '.join(map(str, missing))}")
        if report["format"] == "directory":
            absent = [item for item in requested if not _within(path / "files", item).exists()]
        else:
            with tarfile.open(path, "r:gz") as archive:
                names = {member.name for member in archive}
            absent = [item for item in requested if str(Path("files") / item) not in names]
        if absent:
            raise ValueError(f"Paths absent from archive: {', '.join(map(str, absent))}")
        selected = [
            item
            for item in sorted(set(requested), key=lambda value: len(value.parts))
            if not any(item != parent and item.is_relative_to(parent) for parent in requested)
        ]
    else:
        selected = list(inventory)
    _check_root(destination)
    if report["format"] == "directory" and destination.absolute().is_relative_to(path.absolute()):
        raise ValueError("Restore destination overlaps the archive")
    if destination.exists() or destination.is_symlink():
        raise FileExistsError(f"Restore destination already exists: {destination}")
    preview: dict[str, object] = {
        "archive": str(path),
        "destination": str(destination),
        "selected": [str(key) for key in selected],
        "restore_metadata": restore_metadata,
    }
    if dry_run:
        return {"status": "preview", **preview}
    destination.parent.mkdir(parents=True, exist_ok=True)
    with TemporaryDirectory(prefix=".cw-restore-", dir=destination.parent) as temporary:
        staged = Path(temporary) / "files"
        staged.mkdir(mode=0o700)
        metadata: list[tuple[Path, int, int, int]] = []
        if report["format"] == "directory":
            for relative in inventory:
                _restore_copy(_within(path / "files", relative), staged / relative, metadata)
        else:
            with tarfile.open(path, "r:gz") as archive:
                for member in archive:
                    name = _relative(Path(member.name))
                    if name == Path("manifest.json") and member.isfile():
                        continue
                    if name == Path("files") and member.isdir():
                        continue
                    if not name.is_relative_to("files"):
                        raise ValueError(f"Unexpected archive member: {member.name}")
                    relative = name.relative_to("files")
                    if not any(
                        relative == key
                        or relative.is_relative_to(key)
                        or key.is_relative_to(relative)
                        for key in inventory
                    ):
                        raise ValueError(f"Unexpected archive member: {member.name}")
                    target = _within(staged, relative)
                    if member.isdir():
                        target.mkdir(mode=0o700, parents=True, exist_ok=True)
                    elif member.isfile():
                        target.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
                        stream = archive.extractfile(member)
                        assert stream is not None
                        with stream, target.open("xb") as output:
                            shutil.copyfileobj(stream, output)
                    else:
                        raise ValueError(f"Unsafe archive member: {member.name}")
                    metadata.append((target, member.mode, member.uid, member.gid))
        _verify(staged, inventory)
        if restore_metadata:
            for target, mode, uid, gid in sorted(
                metadata, key=lambda item: len(item[0].parts), reverse=True
            ):
                _set_metadata(target, (mode, uid, gid))
        if requested:
            selection = Path(temporary) / "selection"
            selection.mkdir(mode=0o700)
            parent_metadata: dict[Path, tuple[int, int, int]] = {}
            for relative in selected:
                source = _within(staged, relative)
                target = _within(selection, relative)
                target.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
                if restore_metadata:
                    parent = relative.parent
                    while parent != Path("."):
                        parent_metadata[parent] = _file_metadata(_within(staged, parent))
                        parent = parent.parent
                source.rename(target)
            for parent, settings in sorted(
                parent_metadata.items(), key=lambda item: len(item[0].parts), reverse=True
            ):
                _set_metadata(_within(selection, parent), settings)
            staged = selection
        if destination.exists() or destination.is_symlink():
            raise FileExistsError(f"Restore destination already exists: {destination}")
        _rename_new_directory(staged, destination)
    return {"status": "restored", **preview}
