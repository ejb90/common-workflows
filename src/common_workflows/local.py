"""Foreground Bash launcher, callback processing and interruption recovery."""

import json
import logging
import os
import shlex
import signal
import subprocess
import sys
import time
from concurrent.futures import FIRST_COMPLETED, Future, ThreadPoolExecutor, wait
from contextlib import suppress
from pathlib import Path
from typing import Any

from sqlalchemy import Connection

from . import adoption, archiving, batch, controller, journal, retries, slurm
from .engine import PENDING, TERMINAL, Steps
from .files import _directory, _within, verify
from .models import BashScheduler, Iterator, IteratorInput, Task
from .reuse import prepare, publish
from .specification import bind_attempt_commands
from .store import Row, Store, now, observe, record, rows, run_row, status, step_row, update

log = logging.getLogger(__name__)


def wrapper(directory: Path, attempt: str, *, timed: bool = False) -> str:
    base = directory / "attempts" / attempt
    result = shlex.quote(str(base / "exit"))
    callback_log = shlex.quote(str(base / "callback.log"))
    callback = shlex.join(
        [sys.executable, "-m", "common_workflows", "mediate", str(directory), attempt]
    )
    launch = f"bash {shlex.quote(str(base / 'payload.sh'))}"
    if timed:
        # GNU timeout uses a separate process group. Let the wrapper kill that
        # group if the launcher cancels the run or reaches the hard wallclock.
        launch = f"""set -m
{launch} &
payload=$!
trap 'kill -KILL -- "-$payload" 2>/dev/null; wait "$payload" 2>/dev/null; exit 143' TERM
wait "$payload"
"""
    return f"""#!/usr/bin/env bash
# common-workflows bash-1
finish() {{
    rc=$?
    trap - EXIT
    printf '%s\\n' "$rc" > {result}.tmp && mv {result}.tmp {result} && {callback} > {callback_log} 2>&1 || echo 'Callback failed, reconcile this attempt' >&2
    exit "$rc"
}}
trap finish EXIT
{launch}
"""


def _finish(db: Store, c: Connection, a: str, state: str, **fields: Any) -> None:
    if status(c) == "cancelling":
        state = "cancelled"
    update(c, a, state, **fields)
    db.decide(c, a)


def mediate(db: Store, attempt: str) -> str:
    """Consume only an atomic receipt belonging to this run."""
    with db.read() as c:
        r = c.exec_driver_sql("SELECT address FROM steps WHERE attempt=?", (attempt,)).first()
        if (
            r is None
            and db.multiple
            and c.exec_driver_sql(
                "SELECT 1 FROM attempts WHERE attempt=? AND final_row IS NOT NULL", (attempt,)
            ).first()
        ):
            return "ignored"
        effective = db.execution(c)
        if r is None or not isinstance(effective[r[0]], Task):
            raise ValueError("Unknown task attempt")
        a = r[0]
        if getattr(effective[a].scheduler, "backend", None) == "slurm":
            raise ValueError("Slurm receipts require scheduler evidence. Use reconcile --apply.")
    log.debug("Reading local receipt for %s attempt %s", a, attempt)
    code = int((db.directory / "attempts" / attempt / "exit").read_text())
    if code < 0 or code > 255:
        raise ValueError("Invalid Bash exit status")
    timed_out = batch.payload_timed_out(db.directory, attempt, code)
    with db.write() as c:
        row = step_row(c, a)
        if row["attempt"] != attempt:
            return "ignored"
        if row["state"] not in {"submitting", "running"}:
            if row["exit_code"] != code:
                record(c, a, "conflict", f"Ignored late exit {code}")
            return "ignored"
        state = "verify" if code == 0 else "failed"
        _finish(
            db,
            c,
            a,
            state,
            source="receipt",
            evidence={
                "receipt": "valid",
                "exit_code": code,
                **({"reason": "payload_timeout"} if timed_out else {}),
            },
            exit_code=code,
            detail="payload timeout exceeded"
            if timed_out
            else f"Bash exited {code}"
            if code
            else None,
        )
        return state


def _launch(db: Store, row: Row, step: Task) -> None:
    if not isinstance(step.scheduler, BashScheduler):
        raise TypeError("Cannot run a non-Bash profile locally")
    a, attempt = row["address"], row["attempt"]
    base = db.directory / "attempts" / attempt
    base.mkdir(parents=True)
    (base / "payload.sh").write_text(batch.payload(db, step))
    script = base / "run.sh"
    script.write_text(wrapper(db.directory, attempt, timed=step.timeout is not None))
    assert step.path and step.scheduler
    with (base / "stdout").open("wb") as out, (base / "stderr").open("wb") as err:
        with db.read() as c:
            if not _current(c, a, attempt, "submitting"):
                return
            if status(c) != "running":
                with db.write() as tx:
                    if _current(tx, a, attempt, "submitting"):
                        _finish(db, tx, a, "cancelled")
                return
        log.debug("Launching Bash for %s attempt %s", a, attempt)
        proc = subprocess.Popen(
            ["bash", str(script)],
            cwd=db.workspace / step.path,
            start_new_session=True,
            stdout=out,
            stderr=err,
        )
        start = time.monotonic()
        with db.write() as c:
            if _current(c, a, attempt, "submitting"):
                update(c, a, "running", pid=proc.pid)
        while proc.poll() is None:
            try:
                proc.wait(timeout=0.2)
            except subprocess.TimeoutExpired:
                limit = step.scheduler.wallclock
                timeout = limit is not None and time.monotonic() - start >= limit
                with db.read() as c:
                    cancelling = status(c) == "cancelling"
                if (timeout or cancelling) and not (base / "exit").exists():
                    try:
                        if step.timeout is not None:
                            proc.terminate()
                            with suppress(subprocess.TimeoutExpired):
                                proc.wait(timeout=1)
                        if proc.poll() is None and not (base / "exit").exists():
                            os.killpg(proc.pid, signal.SIGKILL)
                    except ProcessLookupError:
                        pass
                    proc.wait()
                    if batch.read_receipt(db.directory, attempt)[1] == "valid":
                        break
                    with db.write() as c:
                        if _current(c, a, attempt, "running"):
                            _finish(
                                db,
                                c,
                                a,
                                "failed",
                                source="launcher",
                                evidence={
                                    "wrapper_returncode": proc.returncode,
                                    "elapsed_seconds": time.monotonic() - start,
                                    "reason": "wallclock_exceeded" if timeout else "cancelled",
                                },
                                exit_code=proc.returncode,
                                detail="wallclock exceeded" if timeout else "cancelled",
                            )
                    return
    log.info("%s  wrapper returned %s after %.3fs", a, proc.returncode, time.monotonic() - start)
    with db.write() as c:
        if step_row(c, a)["attempt"] != attempt:
            return
        if db.diagnostics:
            record(
                c,
                a,
                "wrapper",
                source="launcher",
                evidence={
                    "wrapper_returncode": proc.returncode,
                    "elapsed_seconds": time.monotonic() - start,
                },
            )
    # Also handles callback failures. Never infer success from a missing receipt.
    _, receipt = batch.read_receipt(db.directory, attempt)
    if receipt == "valid":
        mediate(db, attempt)
    else:
        with db.write() as c:
            if _current(c, a, attempt, "running", "submitting"):
                record(
                    c,
                    a,
                    "unresolved",
                    f"wrapper returned {proc.returncode}, receipt {receipt}",
                    source="launcher",
                    evidence={"receipt": receipt},
                )


def _current(c: Connection, address: str, attempt: str, *states: str) -> bool:
    latest = step_row(c, address)
    return latest["attempt"] == attempt and latest["state"] in states


def _perform(db: Store, row: Row) -> None:
    # A second launcher may see a committed claim just before its worker starts.
    # Serialize the file operations and recheck the claim after taking the lock.
    with db.claim_lock(row["attempt"], wait=True):
        _perform_claim(db, row)


def _check_shared(db: Store, steps: Steps, address: str, task: Task) -> None:
    """Revalidate earlier participants before staging and before accepting new outputs."""
    previous = []
    with db.read() as c:
        for key, sibling in steps.items():
            if key == address:
                break
            if isinstance(sibling, Task) and sibling.path == task.path:
                saved = step_row(c, key)
                if saved["state"] != "succeeded":
                    raise ValueError(f"Shared directory task {key} did not succeed")
                previous.append((key, sibling, saved))
    for key, sibling, saved in previous:
        if verify(sibling, db.workspace, saved["started_ns"]) != json.loads(saved["outputs"]):
            raise ValueError(f"Shared directory outputs changed for {key}")


def _perform_claim(db: Store, row: Row) -> None:
    a = row["address"]
    with db.read() as c:
        if not _current(c, a, row["attempt"], PENDING[row["state"]]):
            return
        steps = db.execution(c)
        candidate = (
            journal.payload(c, a, steps)
            if row["state"] == "ready"
            and any(isinstance(item, IteratorInput) for item in steps[a].inputs)
            else None
        )
        meta = (
            retries.metadata(c, row["attempt"])
            if db.multiple and isinstance(steps[a], Task)
            else None
        )
    step = steps[a]
    phase = PENDING[row["state"]]
    checks: list[Row] = []
    start = time.monotonic()

    extra: Row = {}
    result_phase: str | None = None

    def facts() -> Row:
        return {**extra, "files": checks, "phase_seconds": time.monotonic() - start}

    log.debug("%s  %s attempt %s", a, phase, row["attempt"])
    try:
        if phase in {"assessing", "retrying"}:
            assert isinstance(step, Task)
            if phase == "assessing":
                retries.assess(db, row, step)
            else:
                retries.archive(db, row, step)
            return
        if phase == "submitting":
            assert isinstance(step, Task)
            _launch(db, row, step)
            return
        if phase == "staging":
            if isinstance(step, Task) and db.bound:
                # The claim is already committed. Freeze the complete effective
                # task before staging files or preparing any external work.
                with db.read() as c:
                    already_bound = c.exec_driver_sql(
                        "SELECT bound FROM attempts WHERE attempt=?", (row["attempt"],)
                    ).scalar_one()
                if not already_bound:
                    commands, binding = bind_attempt_commands(step.commands)
                    step = Task.model_validate(
                        {**step.model_dump(mode="json"), "commands": commands}
                    )
                    with db.write() as c:
                        if not _current(c, a, row["attempt"], phase) or status(c) != "running":
                            return
                        c.exec_driver_sql(
                            """UPDATE attempts SET specification=?, binding=?, bound=1
                               WHERE attempt=? AND bound=0""",
                            (step.model_dump_json(), json.dumps(binding), row["attempt"]),
                        )
                    steps = {**steps, a: step}
            if isinstance(step, Task) and step.share_with:
                _check_shared(db, steps, a, step)
            if isinstance(step, Task) and step.archive_from:
                batch.archive_request(db, step)
            with db.read() as c:
                for item in step.inputs:
                    if item.producer and step_row(c, item.producer)["state"] != "succeeded":
                        raise ValueError(f"Producer {item.producer} did not succeed")
            if isinstance(step, Task) and step.restart:
                result_phase = "restart"
            evidence = prepare(
                a,
                steps,
                db.workspace,
                checks,
                candidate=candidate,
                capture=(
                    _within(db.directory, Path("result-inputs") / row["attempt"])
                    if isinstance(step, Task) and step.result and step.result.include_inputs
                    else None
                ),
            )
            if isinstance(step, Task) and step.result:
                extra["result_inputs"] = [
                    item["path"]
                    for item in checks
                    if step.result.include_inputs and item["mode"] != "restart_artifact"
                ]
            if meta and isinstance(step, Task):
                retries.restore(db, step, meta, evidence, checks)
            with db.write() as c:
                if not _current(c, a, row["attempt"], phase):
                    return
                _finish(
                    db,
                    c,
                    a,
                    "active" if step.children or isinstance(step, Iterator) else "executable",
                    source="staging",
                    evidence=facts(),
                    inputs=json.dumps(evidence),
                    started_ns=time.time_ns(),
                )
        else:
            if isinstance(step, Task) and step.share_with:
                _check_shared(db, steps, a, step)
            if isinstance(step, Iterator) and not controller.assess(db, row, step, steps):
                return
            outputs = verify(step, db.workspace, row["started_ns"], checks)
            captured = retries.capture(db, row, step) if isinstance(step, Task) else {}
            if isinstance(step, Task) and step.archive_from:
                result_phase = "archive"
                request = batch.archive_request(db, step)
                for profile in request.profiles:
                    location = archiving.verified_location(
                        profile,
                        request.outputs,
                        run_id=request.run_id,
                        address=request.address,
                        attempt=request.attempt,
                        directory=request.directory,
                    )
                    extra.setdefault("archives", {})[profile.name] = str(location)
            elif step.archives or (isinstance(step, Task) and step.result):
                with db.read() as c:
                    current = step_row(c, a)
                    if current["state"] != phase or current["attempt"] != row["attempt"]:
                        return
                    run = run_row(c)
                if run["status"] != "cancelling":
                    for profile in step.archives:
                        result_phase = "archive"
                        location = archiving.publish(
                            profile,
                            _directory(step, db.workspace),
                            outputs,
                            run_id=run["id"],
                            address=a,
                            attempt=row["attempt"],
                        )
                        extra.setdefault("archives", {})[profile.name] = str(location)
                    if isinstance(step, Task) and step.result:
                        result_phase = "publication"
                        extra["result_id"] = publish(db, step, row, outputs)
            with db.write() as c:
                if _current(c, a, row["attempt"], phase):
                    retries.save(c, row, captured)
                    _finish(
                        db,
                        c,
                        a,
                        "succeeded",
                        source="verification",
                        evidence=facts(),
                        outputs=json.dumps(outputs),
                    )
    except (ValueError, OSError) as exc:
        with db.write() as c:
            if step_row(c, a)["attempt"] != row["attempt"]:
                return
            if step_row(c, a)["state"] == phase:
                if phase in {"assessing", "retrying"}:
                    update(
                        c,
                        a,
                        "cancelled" if status(c) == "cancelling" else "failed",
                        source="retry",
                        detail=str(exc),
                    )
                    db.decide(c)
                    return
                source = {
                    "checking": "verification",
                    "staging": "staging",
                    "submitting": "launcher",
                }[phase]
                reason = checks[-1].get("reason") if checks else None
                if isinstance(exc, FileNotFoundError) and checks:
                    reason = "missing_output" if phase == "checking" else "missing_input"
                if result_phase and (not checks or checks[-1]["status"] == "passed"):
                    reason = result_phase + "_failed"
                if checks and checks[-1]["status"] == "failed":
                    checks[-1]["reason"] = reason or source + "_failed"
                _finish(
                    db,
                    c,
                    a,
                    "failed",
                    source=source,
                    evidence={
                        **facts(),
                        "reason": reason or source + "_failed",
                        "error_type": type(exc).__name__,
                    },
                    detail=str(exc),
                )
            else:
                record(c, a, "unresolved", str(exc))


def drain(db: Store, jobs: int) -> None:
    if jobs < 1:
        raise ValueError("jobs must be positive")
    db.check_mount()
    with ThreadPoolExecutor(max_workers=jobs) as pool:
        pending: set[Future[None]] = set()
        while True:
            while len(pending) < jobs and (row := db.claim()) is not None:
                pending.add(pool.submit(_perform, db, row))
            if not pending and db.shared and batch.dispatch(db):
                continue
            delay = None
            if db.multiple and len(pending) < jobs:
                with db.read() as c:
                    due = (
                        c.exec_driver_sql(
                            "SELECT min(ready_at) FROM attempts JOIN steps USING(attempt) WHERE state='retry'"
                        ).scalar_one()
                        if status(c) == "running"
                        else None
                    )
                if due is not None:
                    delay = min(0.25, max(0.0, due - time.time()))
            if not pending:
                if delay is None:
                    return
                time.sleep(delay)
                continue
            done, pending = wait(pending, timeout=delay, return_when=FIRST_COMPLETED)
            for future in done:
                future.result()


def reconcile(
    directory: Path,
    *,
    apply: bool = False,
    jobs: int = 4,
    fail_attempt: str | None = None,
    adopt_batch: str | None = None,
    job_id: str | None = None,
) -> list[str]:
    db = Store(directory)
    log.info("Reconciliation %s", "apply" if apply else "preview")
    db.check_mount()
    if adopt_batch is not None:
        if fail_attempt is not None:
            raise ValueError("--fail-attempt and --adopt-batch are mutually exclusive")
        return adoption.adopt(db, adopt_batch, job_id, apply)
    if job_id is not None:
        raise ValueError("--job-id requires --adopt-batch")
    if apply and db.shared:
        slurm.preflight()
    with db.read() as c:
        current = rows(c)
    report = []
    if fail_attempt and (not apply or fail_attempt not in {r["attempt"] for r in current.values()}):
        raise ValueError("Supply --apply and a known attempt confirmed to have stopped")
    if db.shared:
        report.extend(batch.inspect_batch(db, current, apply=apply, fail_attempt=fail_attempt))
    for a, r in current.items():
        state = r["state"]
        attempt = r["attempt"]
        if r.get("backend") == "slurm" and state in batch.IN_FLIGHT:
            continue
        if state in TERMINAL | {"waiting", "active"}:
            continue
        receipt = None
        if state in {"submitting", "running"}:
            _, receipt = batch.read_receipt(db.directory, attempt)
            if receipt != "valid" and apply and db.diagnostics:
                with db.write() as c:
                    if _current(c, a, attempt, state):
                        observe(
                            c, r, "receipt", {"availability": receipt, "receipt": receipt}, now()
                        )
        if state in PENDING:
            report.append(f"{a}: pending {state}")
        elif receipt == "valid":
            report.append(f"{a}: replay receipt")
            if apply:
                mediate(db, attempt)
        elif state in {"assessing", "retrying", "checking"} or attempt == fail_attempt:
            pending = {"assessing": "assess", "retrying": "retry", "checking": "verify"}.get(state)
            action = "repeat verification" if state == "checking" else f"repeat {state}"
            if not apply:
                report.append(f"{a}: {action}")
                continue
            with db.claim_lock(attempt, wait=False) as available:
                if not available:
                    report.append(f"{a}: worker active, skipped recovery")
                    continue
                with db.write() as c:
                    if not _current(c, a, attempt, state):
                        continue
                    if pending:
                        update(c, a, pending)
                        db.decide(c)
                    else:
                        _finish(
                            db,
                            c,
                            a,
                            "failed",
                            source="operator",
                            detail="Operator confirmed interrupted attempt",
                        )
                        action = "confirmed failure"
                    report.append(f"{a}: {action}")
        else:
            why = f", receipt {receipt}" if receipt else ""
            report.append(f"{a}: unresolved {state} {attempt}{why}, check before marking failed")
    if apply:
        drain(db, jobs)
    return report
