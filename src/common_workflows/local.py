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
from pathlib import Path
from typing import Any

from sqlalchemy import Connection

from . import batch, slurm
from .engine import PENDING, TERMINAL
from .files import stage, verify
from .models import BashScheduler, Task
from .store import Row, Store, now, observe, record, rows, status, step_row, update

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
        if r is None or not isinstance(db.steps[r[0]], Task):
            raise ValueError("Unknown task attempt")
        a = r[0]
        if getattr(db.steps[a].scheduler, "backend", None) == "slurm":
            raise ValueError("Slurm receipts require scheduler evidence. Use reconcile --apply.")
    log.debug("Reading local receipt for %s attempt %s", a, attempt)
    code = int((db.directory / "attempts" / attempt / "exit").read_text())
    if code < 0 or code > 255:
        raise ValueError("Invalid Bash exit status")
    timed_out = batch.payload_timed_out(db.directory, attempt, code)
    with db.write() as c:
        row = step_row(c, a)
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
    (base / "payload.sh").write_text(batch.render(step))
    script = base / "run.sh"
    script.write_text(wrapper(db.directory, attempt, timed=step.timeout is not None))
    assert step.path and step.scheduler
    with (base / "stdout").open("wb") as out, (base / "stderr").open("wb") as err:
        with db.read() as c:
            if status(c) != "running":
                with db.write() as tx:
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
            if step_row(c, a)["state"] == "submitting":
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
                            try:
                                proc.wait(timeout=1)
                            except subprocess.TimeoutExpired:
                                pass
                        if proc.poll() is None and not (base / "exit").exists():
                            os.killpg(proc.pid, signal.SIGKILL)
                    except ProcessLookupError:
                        pass
                    proc.wait()
                    if batch.read_receipt(db.directory, attempt)[1] == "valid":
                        break
                    with db.write() as c:
                        if step_row(c, a)["state"] == "running":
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
            if step_row(c, a)["state"] in {"running", "submitting"}:
                record(
                    c,
                    a,
                    "unresolved",
                    f"wrapper returned {proc.returncode}, receipt {receipt}",
                    source="launcher",
                    evidence={"receipt": receipt},
                )


def _perform(db: Store, row: Row) -> None:
    a = row["address"]
    step = db.steps[a]
    phase = PENDING[row["state"]]
    checks: list[Row] = []
    start = time.monotonic()

    def facts() -> Row:
        return {"files": checks, "phase_seconds": time.monotonic() - start}

    log.debug("%s  %s attempt %s", a, phase, row["attempt"])
    try:
        if phase == "submitting":
            assert isinstance(step, Task)
            _launch(db, row, step)
            return
        if phase == "staging":
            with db.read() as c:
                for item in step.inputs:
                    if item.producer and step_row(c, item.producer)["state"] != "succeeded":
                        raise ValueError(f"Producer {item.producer} did not succeed")
            evidence = stage(a, db.steps, db.workspace, checks)
            with db.write() as c:
                if step_row(c, a)["state"] != phase:
                    return
                _finish(
                    db,
                    c,
                    a,
                    "active" if step.children else "executable",
                    source="staging",
                    evidence=facts(),
                    inputs=json.dumps(evidence),
                    started_ns=time.time_ns(),
                )
        else:
            outputs = verify(step, db.workspace, row["started_ns"], checks)
            with db.write() as c:
                if step_row(c, a)["state"] == phase:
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
            if step_row(c, a)["state"] == phase:
                source = {
                    "checking": "verification",
                    "staging": "staging",
                    "submitting": "launcher",
                }[phase]
                reason = checks[-1].get("reason") if checks else None
                if isinstance(exc, FileNotFoundError) and checks:
                    reason = "missing_output" if phase == "checking" else "missing_input"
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
            if not pending:
                if db.shared and batch.dispatch(db):
                    continue
                return
            done, pending = wait(pending, return_when=FIRST_COMPLETED)
            for future in done:
                future.result()


def reconcile(
    directory: Path, *, apply: bool = False, jobs: int = 4, fail_attempt: str | None = None
) -> list[str]:
    db = Store(directory)
    log.info("Reconciliation %s", "apply" if apply else "preview")
    db.check_mount()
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
                    if step_row(c, a)["state"] == state:
                        observe(
                            c, r, "receipt", {"availability": receipt, "receipt": receipt}, now()
                        )
        if state in PENDING:
            report.append(f"{a}: pending {state}")
        elif receipt == "valid":
            report.append(f"{a}: replay receipt")
            if apply:
                mediate(db, attempt)
        elif state == "checking":
            report.append(f"{a}: repeat verification")
            if apply:
                with db.write() as c:
                    if step_row(c, a)["state"] == "checking":
                        update(c, a, "verify")
                        db.decide(c)
        elif attempt == fail_attempt:
            with db.write() as c:
                if step_row(c, a)["state"] == state:
                    _finish(
                        db,
                        c,
                        a,
                        "failed",
                        source="operator",
                        detail="Operator confirmed interrupted attempt",
                    )
                    report.append(f"{a}: confirmed failure")
        else:
            why = f", receipt {receipt}" if receipt else ""
            report.append(f"{a}: unresolved {state} {attempt}{why}, check before marking failed")
    if apply:
        drain(db, jobs)
    return report
