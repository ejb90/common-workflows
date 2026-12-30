"""Attempt selection, durable retry decisions and isolated checkpoint copies."""

import json
import time
from pathlib import Path
from uuid import uuid4

from sqlalchemy import Connection

from . import checkpoints
from .files import _directory, _fingerprint, _within
from .models import CheckpointInput, Retry, Task, _check_dependencies, _disjoint, retry_task
from .store import Row, Store, record, status, step_row, update


def base(db: Store, attempt: str) -> Path:
    return _within(db.shared or db.directory, Path("attempts") / attempt)


def metadata(c: Connection, attempt: str) -> Row:
    return dict(
        c.exec_driver_sql("SELECT * FROM attempts WHERE attempt=?", (attempt,)).mappings().one()
    )


def _matches(policy: Retry, row: Row, source: str, facts: Row) -> bool:
    scheduler = row.get("scheduler_state")
    if source == "verification":
        return bool(
            policy.on
            and policy.on.output_verification
            and facts.get("reason") not in {"publication_failed", "archive_failed"}
        )
    if source not in {"receipt", "reconcile", "launcher"} or scheduler == "CANCELLED":
        return False
    timeout = scheduler == "TIMEOUT" or facts.get("reason") in {
        "payload_timeout",
        "wallclock_exceeded",
    }
    code = row.get("exit_code")
    if policy.on is None:
        return bool(timeout or code or scheduler in {"FAILED", "NODE_FAIL", "PREEMPTED"})
    return (
        (timeout and policy.on.timeout)
        or scheduler in policy.on.scheduler_states
        or code in policy.on.exit_codes
    )


def select(db: Store, address: str, policy: Retry, current: Row) -> tuple[Task, Row]:
    """Select one coherent generation. Never mix dumps from different attempts."""
    with db.read() as c:
        effective = db.execution(c)
    # A bound attempt holds its rendered commands in attempts.specification.
    # Select the next generation from the run's template so new attempt inputs
    # can be captured without changing the previous attempt's frozen payload.
    original = db.steps[address] if db.bound else effective[address]
    assert isinstance(original, Task)
    if original.share_with or any(
        isinstance(step, Task) and step.share_with == address for step in effective.values()
    ):
        raise ValueError("Cannot retry a task in a shared directory, fork instead")
    task = retry_task(original, policy)
    _check_dependencies({**effective, address: task})
    requested = [item for item in policy.inputs or [] if isinstance(item, CheckpointInput)]
    if not requested:
        return task, {}
    candidates = [(current["attempt"], current["checkpoints"])]
    if policy.checkpoint_policy == "latest_valid":
        with db.read() as c:
            candidates.extend(
                (a, b)
                for a, b in c.exec_driver_sql(
                    "SELECT attempt,checkpoints FROM attempts WHERE address=? AND number<? ORDER BY number DESC",
                    (address, current["number"]),
                )
            )
    for attempt, raw in candidates:
        evidence = json.loads(raw)
        chosen = {}
        for item in requested:
            info = evidence.get(item.checkpoint, {})
            if info.get("status") != "passed":
                break
            try:
                path = _within(base(db, attempt), Path("checkpoints") / item.checkpoint)
                if _fingerprint(path) != info["sha256"]:
                    break
            except (OSError, ValueError):
                break
            chosen[str(item.destination)] = {
                "attempt": attempt,
                "name": item.checkpoint,
                "sha256": info["sha256"],
            }
        else:
            return task, chosen
    if policy.missing_checkpoint == "initial":
        return original, {}
    return task, {str(i.destination): {"name": i.checkpoint, "attempt": None} for i in requested}


def enqueue(
    c: Connection, row: Row, meta: Row, task: Task, sources: Row, *, manual: bool, delay: int
) -> None:
    """Retire a failed attempt and reserve its successor in one transaction."""
    attempt = uuid4().hex
    address = row["address"]
    c.exec_driver_sql(
        "UPDATE attempts SET final_row=? WHERE attempt=?",
        (json.dumps({**row, "state": "failed"}), row["attempt"]),
    )
    c.exec_driver_sql(
        """INSERT INTO attempts(attempt,address,number,previous,specification,manual,ready_at,sources)
           VALUES(?,?,?,?,?,?,?,?)""",
        (
            attempt,
            address,
            meta["number"] + 1,
            row["attempt"],
            task.model_dump_json(),
            int(manual),
            time.time() + delay,
            json.dumps(sources),
        ),
    )
    update(
        c,
        address,
        "retry",
        source="manual" if manual else "retry",
        evidence={
            "previous_attempt": row["attempt"],
            "number": meta["number"] + 1,
            "sources": sources,
        },
        attempt=attempt,
        started_ns=0,
        inputs=None,
        outputs=None,
        exit_code=None,
        detail=None,
        pid=None,
        batch_token=None,
        array_index=None,
        job_id=None,
        scheduler_state=None,
        cluster=None,
    )


def capture(db: Store, row: Row, task: Task) -> Row:
    if not task.checkpoints or not row["started_ns"]:
        return {}
    return checkpoints.capture(
        task,
        _directory(task, db.workspace),
        base(db, row["attempt"]) / "checkpoints",
        row["started_ns"],
    )


def save(c: Connection, row: Row, captured: Row) -> None:
    if captured:
        c.exec_driver_sql(
            "UPDATE attempts SET checkpoints=? WHERE attempt=?",
            (json.dumps(captured), row["attempt"]),
        )
        record(
            c,
            row["address"],
            "checkpoints",
            source="checkpoint",
            evidence={"checkpoints": captured},
        )


def assess(db: Store, row: Row, task: Task) -> None:
    address, attempt = row["address"], row["attempt"]
    with db.read() as c:
        meta = metadata(c, attempt)
        source, raw = c.exec_driver_sql(
            """SELECT d.source,d.data FROM event_evidence d JOIN events e USING(seq)
               WHERE d.attempt=? AND e.state='failed' ORDER BY seq DESC LIMIT 1""",
            (attempt,),
        ).one()
    captured = capture(db, row, task)
    meta["checkpoints"] = json.dumps(captured)
    policy = task.retry
    candidate = None
    if (
        policy
        and not meta["manual"]
        and meta["number"] < policy.max_attempts
        and _matches(policy, row, source, json.loads(raw))
    ):
        candidate = select(db, address, policy, meta)
    with db.write() as c:
        latest = step_row(c, address)
        if latest["attempt"] != attempt or latest["state"] != "assessing":
            return
        save(c, row, captured)
        if status(c) == "cancelling":
            update(c, address, "cancelled", source="retry")
        elif candidate and policy:
            enqueue(c, latest, meta, *candidate, manual=False, delay=policy.delay)
        else:
            # The original failed event already contains the phase, checks and exit evidence.
            c.exec_driver_sql("UPDATE steps SET state='failed' WHERE attempt=?", (attempt,))
        db.decide(c)


def archive(db: Store, row: Row, task: Task) -> None:
    """A rename on the workspace filesystem is replayable after a lost commit."""
    with db.read() as c:
        previous = metadata(c, row["attempt"])["previous"]
    source = _directory(task, db.workspace)
    destination = _within(base(db, previous), Path("work"))
    if not destination.exists() and source.exists():
        destination.parent.mkdir(parents=True, exist_ok=True)
        source.rename(destination)
    elif destination.exists() and source.exists():
        raise ValueError("Previous workspace already archived and current path occupied")
    with db.write() as c:
        latest = step_row(c, row["address"])
        if latest["attempt"] == row["attempt"] and latest["state"] == "retrying":
            update(
                c,
                row["address"],
                "cancelled" if status(c) == "cancelling" else "ready",
                source="retry",
            )
            db.decide(c)


def restore(db: Store, task: Task, meta: Row, evidence: dict[str, str], checks: list[Row]) -> None:
    sources = json.loads(meta["sources"])
    _disjoint([Path(k) for k in [*sources, *evidence]])
    for key, source in sources.items():
        if not source["attempt"]:
            raise ValueError(f"No verified checkpoint set for {source['name']}")
        origin = _within(base(db, source["attempt"]), Path("checkpoints") / source["name"])
        target = _within(_directory(task, db.workspace), Path(key))
        digest = source["sha256"]
        checkpoints.restore(origin, target, digest)
        evidence[key] = digest
        checks.append(
            {
                "path": key,
                "mode": "checkpoint",
                "status": "passed",
                "sha256": digest.removeprefix("directory:"),
            }
        )
