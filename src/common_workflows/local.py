"""Foreground Bash launcher, callback processing and interruption recovery."""

import json
import os
import shlex
import signal
import subprocess
import sys
import time
from concurrent.futures import FIRST_COMPLETED, Future, ThreadPoolExecutor, wait
from pathlib import Path

from sqlalchemy import Connection

from . import batch, slurm
from .engine import PENDING, TERMINAL
from .files import stage, verify
from .models import BashScheduler, Task
from .store import Row, Store, record, rows, status, step_row, update


def wrapper(directory: Path, attempt: str) -> str:
    base = directory / "attempts" / attempt
    result = shlex.quote(str(base / "exit"))
    callback = shlex.join(
        [sys.executable, "-m", "common_workflows", "mediate", str(directory), attempt]
    )
    return f"""#!/usr/bin/env bash
# common-workflows bash-1
finish() {{
    rc=$?
    trap - EXIT
    printf '%s\\n' "$rc" > {result}.tmp && mv {result}.tmp {result} && {callback} || echo 'Callback failed, reconcile this attempt' >&2
    exit "$rc"
}}
trap finish EXIT
bash {shlex.quote(str(base / "payload.sh"))}
"""


def _finish(db: Store, c: Connection, a: str, state: str, **fields: object) -> None:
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
    code = int((db.directory / "attempts" / attempt / "exit").read_text())
    if code < 0 or code > 255:
        raise ValueError("Invalid Bash exit status")
    with db.write() as c:
        row = step_row(c, a)
        if row["state"] not in {"submitting", "running"}:
            if row["exit_code"] != code:
                record(c, a, "conflict", f"Ignored late exit {code}")
            return "ignored"
        state = "verify" if code == 0 else "failed"
        _finish(db, c, a, state, exit_code=code, detail=f"Bash exited {code}" if code else None)
        return state


def _launch(db: Store, row: Row, step: Task) -> None:
    if not isinstance(step.scheduler, BashScheduler):
        raise TypeError("Cannot run a non-Bash profile locally")
    a, attempt = row["address"], row["attempt"]
    base = db.directory / "attempts" / attempt
    base.mkdir(parents=True)
    (base / "payload.sh").write_text(batch.render(step))
    script = base / "run.sh"
    script.write_text(wrapper(db.directory, attempt))
    assert step.path and step.scheduler
    with (base / "stdout").open("wb") as out, (base / "stderr").open("wb") as err:
        with db.read() as c:
            if status(c) != "running":
                with db.write() as tx:
                    _finish(db, tx, a, "cancelled")
                return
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
                        os.killpg(proc.pid, signal.SIGKILL)
                    except ProcessLookupError:
                        pass
                    proc.wait()
                    with db.write() as c:
                        if step_row(c, a)["state"] == "running":
                            _finish(
                                db,
                                c,
                                a,
                                "failed",
                                exit_code=proc.returncode,
                                detail="wallclock exceeded" if timeout else "cancelled",
                            )
                    return
    # Also handles callback failures. Never infer success from a missing receipt.
    if (base / "exit").exists():
        mediate(db, attempt)
    else:
        with db.write() as c:
            record(c, a, "unresolved", f"wrapper exited {proc.returncode} without a receipt")


def _perform(db: Store, row: Row) -> None:
    a = row["address"]
    step = db.steps[a]
    phase = PENDING[row["state"]]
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
            evidence = stage(a, db.steps, db.workspace)
            with db.write() as c:
                if step_row(c, a)["state"] != phase:
                    return
                _finish(
                    db,
                    c,
                    a,
                    "active" if step.children else "executable",
                    inputs=json.dumps(evidence),
                    started_ns=time.time_ns(),
                )
        else:
            outputs = verify(step, db.workspace, row["started_ns"])
            with db.write() as c:
                if step_row(c, a)["state"] == phase:
                    _finish(db, c, a, "succeeded", outputs=json.dumps(outputs))
    except (ValueError, OSError) as exc:
        with db.write() as c:
            if step_row(c, a)["state"] == phase:
                _finish(db, c, a, "failed", detail=str(exc))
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
        if state in PENDING:
            report.append(f"{a}: pending {state}")
        elif (
            state in {"submitting", "running"}
            and (db.directory / "attempts" / attempt / "exit").exists()
        ):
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
                    _finish(db, c, a, "failed", detail="Operator confirmed interrupted attempt")
                    report.append(f"{a}: confirmed failure")
        else:
            report.append(f"{a}: unresolved {state} {attempt}, check before marking failed")
    if apply:
        drain(db, jobs)
    return report
