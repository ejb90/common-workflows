"""Public local workflow lifecycle."""

import json
import shutil
import time
import warnings
from collections.abc import Mapping
from dataclasses import dataclass
from pathlib import Path
from uuid import uuid4

from . import batch, slurm
from .engine import TERMINAL, Steps, boundary
from .files import check_inputs, copy_reused, stage, verify
from .local import drain
from .models import Database, Workflow, resolve, warnings_for
from .store import Row, Store, record, rows, run_row, uses_slurm


@dataclass(frozen=True)
class Run:
    directory: Path
    id: str
    status: str


def inspect_run(directory: Path) -> Row:
    db = Store(directory)
    with db.read() as c:
        result = run_row(c)
        result.pop("snapshot")
        result["steps"] = rows(c)
        result["events"] = [
            dict(r) for r in c.exec_driver_sql("SELECT * FROM events ORDER BY seq").mappings()
        ]
        return result


def _handle(db: Store) -> Run:
    with db.read() as c:
        row = run_row(c)
    return Run(db.directory, row["id"], row["status"])


def _validate_evidence(db: Store, current: dict[str, Row], addresses: list[str]) -> None:
    errors = []
    for a in addresses:
        r = current[a]
        try:
            if check_inputs(a, db.steps, db.workspace) != json.loads(r["inputs"]):
                raise ValueError("inputs changed")
            if r["state"] == "succeeded" and verify(
                db.steps[a], db.workspace, r["started_ns"]
            ) != json.loads(r["outputs"]):
                raise ValueError("outputs changed")
        except (OSError, ValueError, TypeError) as exc:
            errors.append(f"{a}: {exc}")
    if errors:
        raise ValueError("Rerun prerequisites: " + "; ".join(errors))


def validate_reuse(old: Store, steps: Steps, start: str) -> dict[str, Row]:
    before = boundary(steps, start)
    if boundary(old.steps, start) != before:
        raise ValueError("Prerequisite order changed, rerun from an earlier step")
    with old.read() as c:
        current = rows(c)
    ancestors = {a for a in before if start.startswith(a + "/")}
    errors = []
    for a in before:
        prior = old.steps[a]
        step = steps[a]
        # Ancestors can have changed successors. Their own policies must still match.
        exclude = {"tasks", "database"} if a in ancestors else {"database"}
        if type(prior) != type(step) or prior.model_dump(exclude=exclude) != step.model_dump(
            exclude=exclude
        ):
            errors.append(f"{a}: definition changed")
        elif a not in ancestors and current[a]["state"] != "succeeded":
            errors.append(f"{a}: did not succeed")
    if errors:
        raise ValueError("Rerun prerequisites: " + "; ".join(errors))
    _validate_evidence(old, current, before)
    return {a: current[a] for a in before}


def _reuse(
    old: Store, steps: Steps, start: str, new: Path, current: dict[str, Row]
) -> dict[str, Row]:
    result = {}
    for a, r in current.items():
        inputs = stage(a, steps, new)
        if inputs != json.loads(r["inputs"]):
            raise ValueError(f"{a}: inputs changed during fork")
        if start.startswith(a + "/"):
            result[a] = {"state": "active", "inputs": r["inputs"], "started_ns": time.time_ns()}
        else:
            copy_reused(steps[a], old.workspace, new)
            if verify(steps[a], new, r["started_ns"]) != json.loads(r["outputs"]):
                raise ValueError(f"{a}: outputs changed during fork")
            result[a] = {
                "state": "succeeded",
                "inputs": r["inputs"],
                "outputs": r["outputs"],
                "started_ns": r["started_ns"],
                "reused": 1,
                "evidence": {"prior_attempt": r["attempt"]},
            }
    return result


def validate_boundaries(
    steps: Steps, start_at: str | None, stop_after: str | None, prior: Path | None
) -> None:
    boundary(steps, stop_after)
    before = boundary(steps, start_at)
    if (prior is None) != (start_at is None):
        raise ValueError("Supply prior and start_at together")
    if (
        start_at
        and stop_after
        and stop_after in before
        and not start_at.startswith(stop_after + "/")
    ):
        raise ValueError("Stop boundary precedes start")


def validate_database(
    database: Path, directory: Path | None, shared: Path | None, prior: Path | None
) -> None:
    """Check the proposed location without creating any run files."""
    if shared and database.is_relative_to(shared.resolve()):
        raise ValueError("Keep SQLite outside the shared Slurm directory")
    if directory and database.is_relative_to(directory.resolve()):
        relative = database.relative_to(directory.resolve())
        if not relative.parts or relative.parts[0] in {"work", "attempts", ".database.json"}:
            raise ValueError("Database conflicts with a reserved run path")
    if prior and database.is_relative_to(prior.resolve()):
        raise ValueError("Fork outside the prior run directories")
    for suffix in ("", "-wal", "-shm", "-journal"):
        candidate = Path(str(database) + suffix)
        if candidate.exists() or candidate.is_symlink():
            raise FileExistsError(f"Database file already exists: {candidate}")


def conduct(
    workflow: Workflow,
    *,
    directory: Path | None = None,
    shared_directory: Path | None = None,
    database: Database | None = None,
    jobs: int = 4,
    stop_after: str | None = None,
    prior: Path | None = None,
    start_at: str | None = None,
    origins: Mapping[str, str] | None = None,
) -> Run:
    """Run local tasks and hand off eligible Slurm jobs. Use reconcile to advance batch work."""
    if database is not None:
        workflow = workflow.model_copy(update={"database": database})
    steps = resolve(workflow)
    validate_boundaries(steps, start_at, stop_after, prior)
    if jobs < 1 or not shutil.which("bash"):
        raise ValueError("Local execution requires Bash and positive jobs")
    for warning in warnings_for(workflow):
        warnings.warn(warning, stacklevel=2)
    path = (directory or Path(".common-workflows") / uuid4().hex).resolve()
    shared = shared_directory.resolve() if shared_directory else None
    database_path = workflow.database.path if workflow.database else path / "run.sqlite"
    validate_database(database_path, path, shared, prior)
    if uses_slurm(steps):
        if shared is None:
            raise ValueError(
                "Slurm requires a new shared_directory (--shared-directory) visible at the same path on all nodes"
            )
        if path.is_relative_to(shared) or shared.is_relative_to(path):
            raise ValueError("Use separate directories for local SQLite and shared work")
        slurm.preflight()
    elif shared:
        raise ValueError("shared_directory requires at least one Slurm task")
    old = Store(prior) if prior is not None else None
    if old:
        old.check_mount()
        for candidate in (path, shared, database_path):
            if candidate and any(
                candidate.is_relative_to(base) for base in (old.directory, old.shared) if base
            ):
                raise ValueError("Fork outside the prior run directories")
    if shared and shared.exists():
        raise FileExistsError(f"Shared directory already exists: {shared}")
    evidence = validate_reuse(old, steps, start_at) if old and start_at else {}
    path.mkdir(mode=0o700, parents=True, exist_ok=False)
    if shared:
        shared.mkdir(mode=0o700, parents=True, exist_ok=False)
    work = (shared or path) / "work"
    work.mkdir()
    reused = _reuse(old, steps, start_at, work, evidence) if old and start_at else {}
    db = Store(path, create=True, shared=shared, database=database_path)
    db.initialize(
        workflow, steps, origins or {}, stop_after, _handle(old).id if old else None, reused
    )
    drain(db, jobs)
    return _handle(db)


def resume(directory: Path, *, jobs: int = 4) -> Run:
    if jobs < 1:
        raise ValueError("jobs must be positive")
    db = Store(directory)
    db.check_mount()
    if db.shared:
        slurm.preflight()
    with db.read() as c:
        if run_row(c)["status"] != "paused":
            raise ValueError("Expected a paused run")
        current = rows(c)
    _validate_evidence(
        db, current, [a for a, r in current.items() if r["state"] in {"active", "succeeded"}]
    )
    with db.write() as c:
        if run_row(c)["status"] != "paused":
            raise ValueError("Run is no longer paused")
        c.exec_driver_sql("UPDATE run SET status='running',stop_after=NULL")
        record(c, None, "running", previous="paused", source="resume")
        db.decide(c)
    drain(db, jobs)
    return _handle(db)


def cancel(directory: Path) -> Run:
    db = Store(directory)
    with db.write() as c:
        if run_row(c)["status"] not in TERMINAL:
            db.decide(c, cancel=True)
    if db.shared:
        batch.cancel_jobs(db)
    return _handle(db)
