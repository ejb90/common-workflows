"""Submission-host decisions for Slurm, triggered by reconciliation or completion notices."""

import json
import logging
import shlex
import sys
from contextlib import nullcontext
from pathlib import Path
from uuid import uuid4

from . import adoption, arrays, slurm
from .archive_worker import ArchiveRequest
from .engine import Steps
from .files import _directory
from .models import SlurmScheduler, Task
from .store import Row, Store, now, observe, record, rows, run_row, status, step_row, update

IN_FLIGHT = {"submitted", "running", "submitting"}
FAILED = {
    "BOOT_FAIL",
    "CANCELLED",
    "DEADLINE",
    "FAILED",
    "NODE_FAIL",
    "OUT_OF_MEMORY",
    "PREEMPTED",
    "REVOKED",
    "TIMEOUT",
}


def archive_request(db: Store, task: Task) -> ArchiveRequest:
    address = task.archive_from
    assert address
    with db.read() as c:
        producer = step_row(c, address)
        run_id = run_row(c)["id"]
    if producer["state"] != "succeeded":
        raise ValueError(f"Archive producer {address} did not succeed")
    return ArchiveRequest(
        directory=_directory(db.steps[address], db.workspace),
        outputs=json.loads(producer["outputs"]),
        run_id=run_id,
        address=address,
        attempt=producer["attempt"],
        profiles=task.archives,
    )


def payload(db: Store, task: Task) -> str:
    if not task.archive_from:
        return render(task)
    # A quoted here-document keeps paths literal and avoids command-line size limits.
    request = archive_request(db, task)
    python = shlex.quote(sys.executable)
    if isinstance(task.scheduler, SlurmScheduler):
        python = '"${CW_ARCHIVE_PYTHON:-python3}"'
    command = (
        f"{python} -c 'from common_workflows.archive_worker import main; main()' <<'CW_REQUEST'\n"
        f"{request.model_dump_json()}\nCW_REQUEST"
    )
    return render(task.model_copy(update={"commands": [command]}))


def render(task: Task) -> str:
    commands = "set -eo pipefail\n" + "\n".join(task.commands) + "\n"
    seconds = task.timeout_seconds()
    if seconds is None:
        return "#!/usr/bin/env bash\n" + commands
    assert task.timeout is not None
    # Keep the timer's diagnostics separate from command stderr. A user command
    # may independently return the same status as GNU timeout.
    payload = shlex.quote("exec 2>&3 3>&-\n" + commands)
    return (
        "#!/usr/bin/env bash\n"
        f"exec timeout --verbose --kill-after={task.timeout.grace}s {seconds}s "
        f'bash -c {payload} "$0" "$@" 3>&2 2>"$(dirname -- "$0")/timeout.log"\n'
    )


def payload_timed_out(root: Path, attempt: str, code: int | None) -> bool:
    if code not in {124, 137}:
        return False
    try:
        return (root / "attempts" / attempt / "timeout.log").stat().st_size > 0
    except OSError:
        return False


def preview_arrays(steps: Steps) -> list[Row]:
    """Show possible packs before staging, independent of completion order."""
    addresses = [
        a
        for a, s in steps.items()
        if isinstance(s, Task) and isinstance(s.scheduler, SlurmScheduler)
    ]
    candidates = []
    for members in arrays.group(steps, addresses):
        if len(members) > 1:
            profile = steps[members[0]].scheduler
            assert isinstance(profile, SlurmScheduler)
            candidates.append(
                {"addresses": members, "argument": slurm.array_argument(profile, len(members))}
            )
    return candidates


def _claim(db: Store) -> list[Row]:
    """Commit one batch and freeze its ordinals before writing the dispatch script."""
    with db.write() as c:
        if status(c) != "running":
            return []
        ready = {
            r["address"]: dict(r)
            for r in c.exec_driver_sql(
                "SELECT * FROM steps WHERE state='executable' AND backend='slurm' ORDER BY ordinal"
            ).mappings()
        }
        if not ready:
            return []
        effective = db.execution(c)
        selected = arrays.group(effective, list(ready))[0]
        token = "cw-" + uuid4().hex
        for i, a in enumerate(selected):
            update(
                c, a, "submitting", batch_token=token, array_index=i if len(selected) > 1 else None
            )
        return [{**step_row(c, a), "_task": effective[a]} for a in selected]


def _prepare(db: Store, batch: list[Row]) -> Path:
    assert db.shared
    entries = []
    for row in batch:
        step = row["_task"]
        assert isinstance(step, Task) and step.path
        entries.append(
            (row["address"], row["attempt"], db.workspace / step.path, payload(db, step))
        )
    callback = None
    if mediation := db.workflow.mediation:
        with db.read() as c:
            run_id = run_row(c)["id"]
        callback = arrays.Callback(
            db.directory, run_id, tuple(mediation.command), mediation.timeout
        )
    return arrays.write_batch(db.shared, batch[0]["batch_token"], entries, callback=callback)


def _submitting(latest: Row, claimed: Row) -> bool:
    return (
        latest["state"] == "submitting"
        and latest["attempt"] == claimed["attempt"]
        and latest["batch_token"] == claimed["batch_token"]
    )


def _reject(db: Store, batch: list[Row], reason: str) -> None:
    with db.write() as c:
        for row in batch:
            a = row["address"]
            if _submitting(step_row(c, a), row):
                update(
                    c,
                    a,
                    "cancelled" if status(c) == "cancelling" else "failed",
                    source="submission",
                    detail=reason,
                )
        db.decide(c)


def dispatch(db: Store) -> bool:
    """Submit at most one batch. A missing acknowledgement never triggers a retry."""
    batch = _claim(db)
    if not batch:
        return False
    with db.claim_lock(batch[0]["batch_token"], wait=True):
        return _submit_claim(db, batch)


def _submit_claim(db: Store, batch: list[Row]) -> bool:
    first = batch[0]
    profile = first["_task"].scheduler
    assert isinstance(profile, SlurmScheduler)
    try:
        script = _prepare(db, batch)
        cluster, user = slurm.submission_identity()
    except (ValueError, OSError, slurm.SchedulerError) as exc:
        _reject(db, batch, str(exc))
        return True
    with db.write() as c:
        allowed = status(c) == "running" and all(
            _submitting(step_row(c, r["address"]), r) for r in batch
        )
        if allowed:
            adoption.save_identity(c, batch, cluster, user)
    if not allowed:
        _reject(db, batch, "Submission withdrawn")
        return True
    try:
        logging.getLogger(__name__).info(
            "Submitting %s (%d tasks)", first["batch_token"], len(batch)
        )
        job = slurm.submit(profile, script, first["batch_token"], len(batch), cluster=cluster)
    except slurm.RejectedError as exc:
        _reject(db, batch, str(exc))
        return True
    except slurm.SchedulerError as exc:
        with db.write() as c:
            for r in batch:
                if _submitting(step_row(c, r["address"]), r):
                    record(c, r["address"], "unresolved", str(exc))
        raise slurm.SchedulerError(
            f"Unconfirmed submission {first['batch_token']} in {db.directory}: {exc}"
        ) from exc

    with db.write() as c:
        for r in batch:
            a = r["address"]
            job_id = job if len(batch) == 1 else f"{job}_{r['array_index']}"
            if _submitting(step_row(c, a), r):
                update(
                    c,
                    a,
                    "submitted",
                    job_id=job_id,
                    scheduler_state="SUBMITTED",
                    source="sbatch",
                    evidence={
                        "job_id": job_id,
                        "batch_token": first["batch_token"],
                        "array_index": r["array_index"],
                    },
                    **({"cluster": getattr(job, "cluster", None)} if db.diagnostics else {}),
                )
                record(c, a, "slurm", job_id)
        cancelling = status(c) == "cancelling"
    logging.getLogger(__name__).info("Slurm acknowledged %s as job %s", first["batch_token"], job)
    if cancelling:
        cancel_jobs(db)
    return True


def cancel_jobs(db: Store) -> None:
    """A cancellation request is not a terminal observation."""
    with db.read() as c:
        jobs = [r for r in rows(c).values() if r.get("job_id") and r["state"] in IN_FLIGHT]
    # Each allocation belongs to this run. Cancel once per allocation, including
    # pending elements Slurm has not yet split out into standalone job records.
    allocations: dict[tuple[str, str], list[Row]] = {}
    for r in jobs:
        key = (r["job_id"].split("_")[0], r["batch_token"])
        allocations.setdefault(key, []).append(r)
    errors = []
    for (job, token), members in allocations.items():
        try:
            slurm.cancel(job, token=token, cluster=members[0].get("cluster"))
        except slurm.SchedulerError as exc:
            errors.append(str(exc))
            continue
        with db.write() as c:
            for r in members:
                if step_row(c, r["address"])["attempt"] == r["attempt"]:
                    record(c, r["address"], "cancel_requested", r["job_id"])
    if errors:
        raise slurm.SchedulerError("; ".join(errors))


def read_receipt(shared: Path, attempt: str) -> tuple[int | None, str]:
    try:
        code = int((shared / "attempts" / attempt / "exit").read_text())
    except FileNotFoundError:
        return None, "missing"
    except OSError:
        return None, "unreadable"
    except ValueError:
        return None, "malformed"
    return (code, "valid") if 0 <= code <= 255 else (None, "malformed")


def inspect_batch(
    db: Store, current: dict[str, Row], *, apply: bool, fail_attempt: str | None
) -> list[str]:
    """Require positive terminal evidence. Never infer success from an empty queue."""
    assert db.shared
    tasks = [r for r in current.values() if r["backend"] == "slurm" and r["state"] in IN_FLIGHT]
    groups: dict[str | None, list[str]] = {}
    for r in tasks:
        if r["job_id"]:
            groups.setdefault(r.get("cluster"), []).append(r["job_id"])
    evidence: dict[str | None, dict[str, dict[str, str]]] = {}
    at = now()
    try:
        observations = {}
        for cluster, ids in groups.items():
            evidence[cluster] = {}
            observations[cluster] = slurm.inspect_jobs(
                ids, evidence=evidence[cluster], cluster=cluster
            )
    except slurm.SchedulerError:
        if apply and db.diagnostics:
            with db.write() as c:
                for row in tasks:
                    if row["job_id"]:
                        observe(c, row, "scheduler", {"availability": "query_failed"}, at)
        raise
    report = []
    cancelling = False
    if not apply:
        with db.read() as c:
            cancelling = status(c) == "cancelling"
    for r in tasks:
        a, attempt = r["address"], r["attempt"]
        job = r["job_id"]
        cluster = r.get("cluster")
        observed = observations.get(cluster, {}).get(job)
        code, receipt = read_receipt(db.shared, attempt)
        timed_out = payload_timed_out(db.shared, attempt, code)
        facts: Row = {
            **evidence.get(cluster, {}).get(job, {}),
            "availability": "available" if observed else "delayed" if job else "unconfirmed",
            "receipt": receipt,
            "receipt_code": code,
        }
        logging.getLogger(__name__).debug(
            "%s job %s state=%s receipt=%s exit=%s", a, job, observed, receipt, code
        )
        state = r["state"]
        detail = None
        if observed in FAILED:
            state = "failed"
            detail = (
                "payload timeout exceeded (Slurm FAILED)"
                if timed_out and observed == "FAILED"
                else f"Slurm {observed}"
            )
        elif observed == "COMPLETED" and code is not None:
            state = "verify" if code == 0 else "failed"
            detail = (
                "payload timeout exceeded" if timed_out else f"Bash exited {code}" if code else None
            )
        elif not observed or observed == "COMPLETED":
            if attempt == fail_attempt:
                state = "failed"
                detail = "Operator confirmed interrupted attempt"
            else:
                report.append(
                    f"{a}: unresolved {job or r['batch_token']} attempt {attempt}, "
                    f"Slurm {observed or 'unknown'}, receipt {code} ({receipt})"
                )
                if apply and db.diagnostics:
                    with db.write() as c:
                        if step_row(c, a)["state"] == r["state"]:
                            observe(c, r, "scheduler", facts, at)
                continue
        elif observed == "RUNNING":
            state = "running"
        message = f"{a}: Slurm {job} {observed or 'unknown'}"
        if observed == "PENDING" and facts.get("reason"):
            message += f" ({facts['reason']})"
        if not apply:
            if state in {"verify", "failed"} and cancelling:
                state = "cancelled"
            report.append(f"{message} → {state}")
            continue
        # A missing acknowledgement may simply mean sbatch is still running.
        guard = (
            db.claim_lock(r["batch_token"], wait=False)
            if attempt == fail_attempt and r["state"] == "submitting" and r["batch_token"]
            else nullcontext(True)
        )
        with guard as available:
            if not available:
                report.append(f"{a}: submission active, skipped recovery")
                continue
            with db.write() as c:
                latest = step_row(c, a)
                if (
                    latest["attempt"] != attempt
                    or latest["state"] != r["state"]
                    or latest["job_id"] != job
                ):
                    continue
                observe(c, r, "scheduler", facts, at)
                if state in {"verify", "failed"}:
                    if status(c) == "cancelling":
                        state = "cancelled"
                    update(
                        c,
                        a,
                        state,
                        source="operator"
                        if detail == "Operator confirmed interrupted attempt"
                        else "reconcile",
                        evidence={
                            "receipt": receipt,
                            "exit_code": code,
                            "scheduler_state": observed,
                            **({"payload_timeout": True} if timed_out else {}),
                            **(
                                {"reason": "payload_timeout"}
                                if timed_out and observed in {"FAILED", "COMPLETED"}
                                else {}
                            ),
                        },
                        scheduler_state=observed,
                        exit_code=code,
                        detail=detail,
                    )
                    db.decide(c, a)
                elif latest["scheduler_state"] != observed:
                    update(c, a, state, scheduler_state=observed)
                report.append(f"{message} → {state}")
    return report
