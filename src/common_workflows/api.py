"""Public local workflow lifecycle."""

import json
import shutil
import time
import warnings
from collections.abc import Mapping
from dataclasses import dataclass, field
from pathlib import Path
from uuid import uuid4

from . import batch, checkpoints, journal, retries, slurm
from .archiving import archive_result as archive_result
from .engine import TERMINAL, Steps, boundary
from .files import _fingerprint, _within, copy_reused, verify
from .local import drain
from .models import (
    Database,
    Iterator,
    IteratorInput,
    Retry,
    SharedStoreConfig,
    Task,
    Workflow,
    resolve,
    warnings_for,
)
from .reuse import prepare, published, repository
from .specification import SpecificationMetadata
from .store import Row, Store, record, rows, run_row, update, uses_slurm


@dataclass(frozen=True)
class Run:
    directory: Path
    id: str
    status: str
    results: dict[str, str] = field(default_factory=dict, hash=False)


def inspect_run(directory: Path) -> Row:
    db = Store(directory)
    with db.read() as c:
        result = run_row(c)
        result.pop("snapshot")
        result["steps"] = rows(c)
        if db.dynamic:
            result["iterations"] = journal.entries(c)
        result["events"] = [
            dict(r) for r in c.exec_driver_sql("SELECT * FROM events ORDER BY seq").mappings()
        ]
        return result


def _handle(db: Store) -> Run:
    with db.read() as c:
        row = run_row(c)
        return Run(db.directory, row["id"], row["status"], published(c))


def _checkpoint_inputs(db: Store, sources: str, destination: Path | None = None) -> dict[str, str]:
    """Validate immutable seeds separately from files updated by the solver."""
    inputs = {}
    for key, item in json.loads(sources).items():
        relative = Path("checkpoints") / item["name"]
        origin = _within(retries.base(db, item["attempt"]), relative)
        digest = item["sha256"]
        if destination:
            target = _within(destination, Path("attempts") / item["attempt"] / relative)
            checkpoints.restore(origin, target, digest)
        elif _fingerprint(origin) != digest:
            raise ValueError(f"Checkpoint changed: {key}")
        inputs[key] = digest
    return inputs


def _validate_evidence(db: Store, current: dict[str, Row], addresses: list[str]) -> None:
    with db.read() as c:
        results = published(c)
        effective = db.execution(c)
        candidates = {
            a: journal.payload(c, a, effective)
            for a in addresses
            if any(isinstance(item, IteratorInput) for item in effective[a].inputs)
        }
        sources: dict[str, str] = (
            dict(
                c.exec_driver_sql(
                    "SELECT attempt,sources FROM attempts WHERE final_row IS NULL"
                ).all()
            )
            if db.multiple
            else {}
        )
    errors = []
    for a in addresses:
        r = current[a]
        try:
            if a in results:
                repository(db.steps).verify(results[a])
            inputs = prepare(
                a, effective, db.workspace, validate_only=True, candidate=candidates.get(a)
            )
            inputs.update(_checkpoint_inputs(db, sources.get(r["attempt"], "{}")))
            if inputs != json.loads(r["inputs"]):
                raise ValueError("inputs changed")
            if r["state"] == "succeeded" and verify(
                effective[a], db.workspace, r["started_ns"]
            ) != json.loads(r["outputs"]):
                raise ValueError("outputs changed")
        except (OSError, ValueError, TypeError) as exc:
            errors.append(f"{a}: {exc}")
    if errors:
        raise ValueError("Rerun prerequisites: " + "; ".join(errors))


def validate_reuse(old: Store, steps: Steps, start: str) -> dict[str, Row]:
    before = boundary(steps, start)
    if boundary(old.base_steps, start) != before:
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
        if type(prior) is not type(step) or prior.model_dump(exclude=exclude) != step.model_dump(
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
    with old.read() as c:
        results = published(c)
        effective = old.execution(c)
        overrides = (
            {
                a: (spec, sources)
                for a, spec, sources in c.exec_driver_sql(
                    "SELECT address,specification,sources FROM attempts WHERE final_row IS NULL AND specification IS NOT NULL"
                )
            }
            if old.multiple
            else {}
        )
    for a, r in current.items():
        inputs = prepare(a, effective, new, reused=True)
        if a in overrides:
            inputs.update(_checkpoint_inputs(old, overrides[a][1], new.parent))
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
                "overrides": overrides.get(a),
                "evidence": {
                    "prior_attempt": r["attempt"],
                    **({"result_id": results[a]} if a in results else {}),
                },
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
        if not relative.parts or relative.parts[0] in {
            "work",
            "attempts",
            ".database.json",
            "result-inputs",
            ".recovery",
        }:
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
    config: SpecificationMetadata | None = None,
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
    stores = {profile.destination for step in steps.values() for profile in step.archives}
    location = workflow.result_store
    store_path = location.root if isinstance(location, SharedStoreConfig) else location
    for destination in stores | ({store_path} if isinstance(store_path, Path) else set()):
        root = destination.resolve()
        label = "result_store" if destination == store_path else "archive destination"
        for base in (
            path,
            shared,
            database_path,
            old.directory if old else None,
            old.shared if old else None,
        ):
            if base and (root.is_relative_to(base) or base.is_relative_to(root)):
                raise ValueError(f"Keep {label} separate from run, database and shared directories")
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
        workflow,
        steps,
        origins or {},
        stop_after,
        _handle(old).id if old else None,
        reused,
        config=config,
        jobs=jobs,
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


def retry(directory: Path, step: str, *, override: Retry | None = None, jobs: int = 4) -> Run:
    """Reopen failed ancestors and issue one explicit additional attempt."""
    if jobs < 1:
        raise ValueError("jobs must be positive")
    db = Store(directory)
    db.check_mount()
    with db.read() as c:
        effective = db.execution(c)
    task = effective.get(step)
    if not isinstance(task, Task) or not db.multiple:
        raise ValueError("Expected a full task address in a run with attempt history")
    with db.read() as c:
        current = rows(c)
        row = current[step]
        if run_row(c)["status"] != "failed" or row["state"] != "failed":
            raise ValueError("Expected a failed task in a failed run")
        meta = retries.metadata(c, row["attempt"])
        previous_retries = set(
            c.exec_driver_sql(
                "SELECT address FROM attempts WHERE number>1 AND final_row IS NULL"
            ).scalars()
        )
    ancestors = [a for a in current if step.startswith(a + "/")]
    reopen: list[str] = []
    for a in ancestors:
        group = effective[a]
        assert isinstance(group, Workflow)
        if current[a]["state"] != "failed":
            raise ValueError("Cannot reopen a completed group")
        # Only reopen whole skipped branches. A completed peer can contain
        # intentionally skipped descendants under its own failure policy.
        branch = a + "/" + step[len(a) + 1 :].split("/")[0]
        for other, sibling in current.items():
            if other.rpartition("/")[0] != a or other == branch:
                continue
            if sibling["state"] == "skipped":
                # A skip can also stop an already staged task or a retry.
                # Never admit its existing workspace or override implicitly.
                skipped = [k for k in current if k == other or k.startswith(other + "/")]
                for k in skipped:
                    if (
                        current[k]["state"] != "skipped"
                        or current[k]["started_ns"]
                        or k in previous_retries
                    ):
                        raise ValueError(
                            f"Cannot safely reopen {k}: work was staged or retried, fork instead"
                        )
                reopen.extend(skipped)
            elif group.mode == "serial" and sibling["ordinal"] > row["ordinal"]:
                raise ValueError("Downstream work already started, fork instead")
    _validate_evidence(
        db, current, [a for a, r in current.items() if a in ancestors or r["state"] == "succeeded"]
    )
    policy = override or task.retry or Retry()
    selected = retries.select(db, step, policy, meta)
    if db.shared:
        slurm.preflight()
    with db.write() as c:
        if run_row(c)["status"] != "failed" or rows(c) != current:
            raise ValueError("Run changed during retry")
        c.exec_driver_sql("UPDATE run SET status='running'")
        record(c, None, "running", previous="failed", source="manual")
        for a in ancestors:
            if isinstance(db.steps[a], Iterator):
                c.exec_driver_sql(
                    "UPDATE iterations SET decision='pending',attempt=NULL WHERE parent=? AND decision='failed' AND state IS NULL",
                    (a,),
                )
            update(c, a, "active", source="manual")
        for a in reopen:
            if isinstance(db.steps[a], Iterator):
                c.exec_driver_sql(
                    "UPDATE iterations SET decision='pending',attempt=NULL WHERE parent=? AND decision='skipped'",
                    (a,),
                )
            update(c, a, "waiting", source="manual")
        retries.enqueue(c, row, meta, *selected, manual=True, delay=policy.delay)
        db.decide(c)
    drain(db, jobs)
    return _handle(db)
