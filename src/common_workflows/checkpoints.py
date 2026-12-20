"""Verify and copy independent restart checkpoints for one execution attempt."""

from pathlib import Path
from tempfile import TemporaryDirectory
from typing import Any

from .files import _copy, _fingerprint, _within, verify
from .models import Task
from .results import _check_root


def restore(source: Path, target: Path, digest: str) -> None:
    """Copy verified content atomically. Replays accept only identical destinations."""
    _check_root(source)
    _check_root(target)
    if _fingerprint(source) != digest:
        raise ValueError(f"Checkpoint checksum mismatch: {source}")
    target.parent.mkdir(parents=True, exist_ok=True)
    if not target.exists() and not target.is_symlink():
        with TemporaryDirectory(dir=target.parent) as temp:
            pending = Path(temp) / "payload"
            _copy(source, pending)
            if _fingerprint(pending) != digest:
                raise ValueError(f"Checkpoint changed during copy: {source}")
            pending.rename(target)
    if _fingerprint(target) != digest:
        raise ValueError(f"Conflicting checkpoint destination: {target}")


def capture(
    task: Task, directory: Path, target: Path, started_ns: int
) -> dict[str, dict[str, Any]]:
    """Keep per-name evidence even if a different checkpoint is unavailable."""
    evidence: dict[str, dict[str, Any]] = {}
    for name, output in task.checkpoints.items():
        checks: list[dict[str, Any]] = []
        try:
            _check_root(directory)
            single = task.model_copy(update={"path": Path("."), "outputs": [output]})
            digest = verify(single, directory, started_ns, checks)[str(output.path)]
            restore(_within(directory, output.path), _within(target, Path(name)), digest)
            evidence[name] = {**checks[0], "sha256": digest}
        except (OSError, ValueError) as exc:
            evidence[name] = {
                **(checks[0] if checks else {"path": str(output.path)}),
                "status": "failed",
                "detail": str(exc),
            }
    return evidence
