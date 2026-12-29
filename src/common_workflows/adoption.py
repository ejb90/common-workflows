"""Recover a lost acknowledgement under the submission lock."""

import json
import re
import time
from contextlib import nullcontext
from pathlib import Path

from sqlalchemy import Connection

from . import slurm
from .files import _within
from .store import Row, Store, record, status, update


def members(batch: list[Row]) -> list[Row]:
    return [{k: r[k] for k in ("address", "attempt", "array_index")} for r in batch]


def save_identity(c: Connection, batch: list[Row], cluster: str, user: str) -> None:
    record(
        c,
        None,
        "submission_identity",
        batch[0]["batch_token"],
        source="submission",
        evidence={
            "cluster": cluster,
            "user": user,
            "started_ns": time.time_ns(),
            "members": members(batch),
        },
    )


def _event(c: Connection, token: str, state: str) -> Row | None:
    data = c.exec_driver_sql(
        """SELECT data FROM events JOIN event_evidence USING(seq)
        WHERE state=? AND detail=? AND address IS NULL""",
        (state, token),
    ).scalar_one_or_none()
    return json.loads(data) if data else None


def _pending(c: Connection, token: str, identity: Row) -> list[Row]:
    batch = [
        dict(r)
        for r in c.exec_driver_sql(
            "SELECT * FROM steps WHERE batch_token=? ORDER BY array_index", (token,)
        ).mappings()
    ]
    if (
        not batch
        or members(batch) != identity["members"]
        or any(
            r["state"] != "submitting"
            or r["job_id"] is not None
            or r["backend"] != "slurm"
            or r["array_index"] != (i if len(batch) > 1 else None)
            for i, r in enumerate(batch)
        )
    ):
        raise ValueError("Batch changed or no longer submitting")
    return batch


def _verify_map(db: Store, token: str, batch: list[Row]) -> None:
    assert db.shared
    path = _within(db.shared, Path("batches") / token / "index.json")
    if not path.is_file():
        raise ValueError("Missing frozen index.json")
    data = json.loads(path.read_text(encoding="utf-8"))
    if not isinstance(data, list) or len(data) != len(batch):
        raise ValueError("Incomplete frozen index.json")
    for i, (item, row) in enumerate(zip(data, batch, strict=True)):
        if (
            not isinstance(item, dict)
            or type(item.get("index")) is not int
            or item.get("index") != i
            or item.get("address") != row["address"]
            or item.get("attempt") != row["attempt"]
        ):
            raise ValueError("Frozen index.json conflicts with batch claims")


def adopt(db: Store, token: str, job_id: str | None, apply: bool) -> list[str]:
    if not db.shared or not re.fullmatch(r"cw-[0-9a-f]{32}", token):
        raise ValueError("Expected a Slurm batch token")
    if apply != (job_id is not None) or (
        job_id is not None and not re.fullmatch("[1-9][0-9]*", job_id)
    ):
        raise ValueError("Use --job-id ID and --apply together for adoption")
    with db.claim_lock(token, wait=False) if apply else nullcontext(True) as available:
        if not available:
            raise ValueError("Submission active, cannot adopt batch")
        try:
            with db.read() as c:
                identity = _event(c, token, "submission_identity") if db.diagnostics else None
                if not identity:
                    raise ValueError("Missing saved submission identity")
                prior = _event(c, token, "adopted")
                if prior:
                    if job_id and prior["job_id"] != job_id:
                        raise ValueError("Different allocation already adopted")
                    return [f"{token} already adopted as {prior['job_id']}"]
                batch = _pending(c, token, identity)
            _verify_map(db, token, batch)
            cluster, user = identity["cluster"], identity["user"]
            candidate = slurm.find_allocation(
                cluster, user, token, identity["started_ns"], len(batch)
            )
            summary = f"{token} cluster={cluster} user={user} candidate={candidate} indices={[r['array_index'] for r in batch]}"
            if not apply:
                return [summary]
            if candidate != job_id:
                raise ValueError(f"Stale selection, {summary}")
            db.check_mount()
            _verify_map(db, token, batch)
        except (ValueError, OSError, slurm.SchedulerError) as exc:
            if apply:
                raise ValueError(f"{token} unresolved: {exc}") from exc
            return [f"{token} unresolved: {exc}"]
        with db.write() as c:
            if _event(c, token, "submission_identity") != identity:
                raise ValueError("Submission identity changed")
            for row in _pending(c, token, identity):
                index = row["array_index"]
                job = candidate if index is None else f"{candidate}_{index}"
                update(
                    c,
                    row["address"],
                    "submitted",
                    job_id=job,
                    cluster=cluster,
                    scheduler_state="SUBMITTED",
                    source="adoption",
                    evidence={"job_id": job, "batch_token": token, "array_index": index},
                )
                record(c, row["address"], "slurm", job)
            record(
                c,
                None,
                "adopted",
                token,
                source="operator",
                evidence={**identity, "job_id": candidate},
            )
            cancelling = status(c) == "cancelling"
    if cancelling:
        from .batch import cancel_jobs

        cancel_jobs(db)
    return [f"Adopted {summary}"]
