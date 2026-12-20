"""Publish immutable, independently verified copies of step outputs or result artifacts."""

import json
from collections.abc import Sequence
from pathlib import Path
from tempfile import TemporaryDirectory

from .files import _copy, _fingerprint, _within
from .models import Archive, _disjoint, _key, _relative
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
    parents: dict[Path, set[str]] = {}
    for path in selected:
        while path.parts:
            parents.setdefault(path.parent, set()).add(path.name)
            path = path.parent
    for parent, expected in parents.items():
        if {p.name for p in (files / parent).iterdir()} != expected:
            raise ValueError(f"Unexpected archive contents: {files / parent}")


def _step_archive(
    archive: Archive,
    outputs: dict[str, str],
    *,
    run_id: str,
    address: str,
    attempt: str,
) -> tuple[Path, dict[Path, str], dict[str, object]]:
    relative = Path(_key(run_id)) / _relative(Path(address)) / _key(attempt) / _key(archive.name)
    paths = archive.outputs if archive.outputs is not None else [Path(name) for name in outputs]
    if not paths or any(str(path) not in outputs for path in paths):
        raise ValueError("Archive requires verified outputs")
    _disjoint(paths)
    selected = {_relative(path): outputs[str(path)] for path in paths}
    return (
        _within(archive.destination, relative),
        selected,
        {"run_id": run_id, "address": address, "attempt": attempt, "name": archive.name},
    )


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
        archive, outputs, run_id=run_id, address=address, attempt=attempt
    )
    return _publish(target, directory, selected, provenance)


def verified_location(
    archive: Archive, outputs: dict[str, str], *, run_id: str, address: str, attempt: str
) -> Path:
    """Check the worker's inventory without repeating the transfer or hashing on the submit host."""
    target, selected, provenance = _step_archive(
        archive, outputs, run_id=run_id, address=address, attempt=attempt
    )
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
) -> Path:
    """Archive named artifacts from a local result store without accessing the producing run."""
    profile = Archive(name=name, destination=destination)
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
    target = _within(profile.destination, Path(result_id) / profile.name)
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


def _publish(
    target: Path, directory: Path, selected: dict[Path, str], provenance: dict[str, object]
) -> Path:
    _check_root(target)
    source = directory.resolve()
    if target.resolve().is_relative_to(source) or source.is_relative_to(target.resolve()):
        raise ValueError("Archive destination overlaps the source workspace")
    manifest = _manifest(selected, provenance)
    _verify(directory, selected)
    if not target.exists():
        target.parent.mkdir(parents=True, exist_ok=True)
        with TemporaryDirectory(dir=target.parent) as temporary:
            pending = Path(temporary) / "archive"
            pending.mkdir(mode=0o700)
            for path in selected:
                _copy(_within(directory, path), pending / "files" / path)
            (pending / "manifest.json").write_bytes(manifest)
            _validate(pending, manifest, selected)
            _verify(directory, selected)
            if not target.exists():
                try:
                    pending.rename(target)
                except OSError:
                    # A concurrent publisher may have won the rename.
                    if not target.exists():
                        raise
    _validate(target, manifest, selected)
    return target
