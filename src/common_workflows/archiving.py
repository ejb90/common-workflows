"""Publish immutable, independently verified copies of selected step outputs."""

import json
from pathlib import Path
from tempfile import TemporaryDirectory

from .files import _copy, _fingerprint, _within
from .models import Archive, _disjoint, _key, _relative
from .results import _check_root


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
    relative = Path(_key(run_id)) / _relative(Path(address)) / _key(attempt) / _key(archive.name)
    target = _within(archive.destination, relative)
    _check_root(target)
    source = directory.resolve()
    if target.resolve().is_relative_to(source) or source.is_relative_to(target.resolve()):
        raise ValueError("Archive destination overlaps the source workspace")
    paths = archive.outputs if archive.outputs is not None else [Path(name) for name in outputs]
    if not paths or any(str(path) not in outputs for path in paths):
        raise ValueError("Archive requires verified outputs")
    _disjoint(paths)
    selected = {_relative(path): outputs[str(path)] for path in paths}
    manifest = (
        json.dumps(
            {
                "version": 1,
                "run_id": run_id,
                "address": address,
                "attempt": attempt,
                "name": archive.name,
                "outputs": {str(k): v for k, v in selected.items()},
            },
            sort_keys=True,
            indent=2,
        )
        + "\n"
    ).encode()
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
