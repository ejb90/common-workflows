"""One-shot Slurm completion notifications on the host owning SQLite.

The transport sends identity only. A future service can deliver the same
notice to the same advancement logic without changing scheduler evidence.
"""

import fcntl
import json
import logging
import re
import socket
import subprocess
import sys
import time
from concurrent.futures import Future, ThreadPoolExecutor
from pathlib import Path
from typing import Literal

from pydantic import BaseModel, ConfigDict, Field

from . import batch, local, slurm
from .files import _within
from .store import Store, rows, run_row

log = logging.getLogger(__name__)


class Notice(BaseModel):
    model_config = ConfigDict(extra="forbid")

    version: Literal[1]
    directory: Path
    run_id: str = Field(pattern=r"^[a-f0-9]{32}$")
    attempt: str = Field(pattern=r"^[a-f0-9]{32}$")


def _owner(db: Store, run_id: str) -> int:
    if not db.shared or not db.workflow.mediation:
        raise ValueError("Slurm mediation is not enabled for this run")
    with db.read() as c:
        run = run_row(c)
    if run["id"] != run_id:
        raise ValueError("Slurm notification belongs to a different run")
    settings = json.loads(run["snapshot"])
    if settings["mediation_host"] != socket.gethostname():
        raise ValueError("Slurm notifications must run on the original submission host")
    db.check_mount()
    return int(settings["mediation_jobs"])


def notify(message: str) -> str:
    """Queue a wakeup, handing the exclusive worker lock to a detached child."""
    if len(message) > 65536:
        raise ValueError("Slurm notification exceeds size limit")
    notice = Notice.model_validate_json(message)
    if not notice.directory.is_absolute():
        raise ValueError("Expected an absolute run directory")
    db = Store(notice.directory)
    _owner(db, notice.run_id)
    assert db.shared
    with db.read() as c:
        task = c.exec_driver_sql(
            "SELECT state FROM steps WHERE backend='slurm' AND attempt=?", (notice.attempt,)
        ).scalar_one_or_none()
    if task not in batch.IN_FLIGHT:
        return "ignored"
    if batch.read_receipt(db.shared, notice.attempt)[1] != "valid":
        raise ValueError("Missing or invalid Slurm receipt")
    slurm.preflight()

    # Keep the inbox lock only while adding a notice or retiring a worker.
    # This closes the race between a last empty check and a concurrent enqueue.
    with db.claim_lock("mediation-inbox", wait=True):
        recovery = _within(db.directory, Path(".recovery"))
        inbox = _within(recovery, Path("notices"))
        inbox.mkdir(mode=0o700, exist_ok=True)
        marker = _within(inbox, Path(notice.attempt))
        if not marker.exists():
            marker.touch(mode=0o600, exist_ok=False)
        with _within(recovery, Path("mediation-worker")).open("a") as lease:
            try:
                fcntl.flock(lease, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError:
                return "queued"
            with _within(recovery, Path("mediation.log")).open("a") as output:
                subprocess.Popen(
                    [
                        sys.executable,
                        "-m",
                        "common_workflows.mediation",
                        str(db.directory),
                        notice.run_id,
                        str(lease.fileno()),
                    ],
                    stdin=subprocess.DEVNULL,
                    stdout=output,
                    stderr=subprocess.STDOUT,
                    pass_fds=(lease.fileno(),),
                    start_new_session=True,
                )
            # Closing our copy leaves the lock held by the child.
    return "queued"


def _inspect(db: Store) -> None:
    db.check_mount()
    with db.read() as c:
        current = rows(c)
    batch.inspect_batch(db, current, apply=True, fail_attempt=None)


def advance(db: Store, jobs: int) -> None:
    """Reconcile scheduler evidence and run newly eligible work once."""
    _inspect(db)
    local.drain(db, jobs)


def _serve(db: Store, run_id: str, lease: int) -> None:
    jobs = _owner(db, run_id)
    config = db.workflow.mediation
    assert config is not None
    inbox = _within(db.directory, Path(".recovery/notices"))
    deadlines: dict[str, float] = {}
    delay = 0.25
    checked_at = 0.0
    draining: Future[None] | None = None
    drain_requested = False
    with ThreadPoolExecutor(max_workers=1) as executor:
        while True:
            with db.claim_lock("mediation-inbox", wait=True):
                markers = list(inbox.iterdir())
                active: set[str] = set()
                if markers:
                    with db.read() as c:
                        active = {
                            attempt
                            for attempt, state in c.exec_driver_sql(
                                "SELECT attempt,state FROM steps WHERE backend='slurm'"
                            )
                            if state in batch.IN_FLIGHT
                        }
                now = time.monotonic()
                for marker in markers:
                    attempt = marker.name
                    if not re.fullmatch(r"[0-9a-f]{32}", attempt):
                        continue
                    if attempt not in active:
                        marker.unlink()
                        deadlines.pop(attempt, None)
                    elif attempt not in deadlines:
                        deadlines[attempt] = now + config.follow_up
                        delay = 0.25
                    elif deadlines[attempt] <= checked_at:
                        log.warning("No terminal evidence for %s. Run reconcile --apply.", attempt)
                        marker.unlink()
                        del deadlines[attempt]
                if not deadlines and draining is None:
                    fcntl.flock(lease, fcntl.LOCK_UN)
                    return

            if deadlines:
                # Make a final observation at the deadline before dropping a notice.
                checked_at = time.monotonic()
                try:
                    _inspect(db)
                except slurm.SchedulerError:
                    log.exception("Slurm check failed. Inspect the run with reconcile.")
                else:
                    drain_requested = True

            if draining is not None and draining.done():
                try:
                    draining.result()
                except slurm.SchedulerError:
                    log.exception("Slurm dispatch failed. Inspect the run with reconcile.")
                draining = None
            if draining is None and drain_requested:
                # The previous drain may have checked for work before the poll committed it.
                draining = executor.submit(local.drain, db, jobs)
                drain_requested = False

            if deadlines:
                time.sleep(min(delay, max(0, min(deadlines.values()) - time.monotonic())))
                delay = min(5.0, delay * 2)
            else:
                time.sleep(0.25)


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(message)s")
    _serve(Store(Path(sys.argv[1])), sys.argv[2], int(sys.argv[3]))
