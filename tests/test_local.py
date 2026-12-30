"""Exercise the process boundary and durable actions, including interrupted launches."""

import subprocess
import sys
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import pytest

from common_workflows import (
    BashScheduler,
    Input,
    Output,
    Task,
    Workflow,
    cancel,
    conduct,
    inspect_run,
    reconcile,
    resolve,
)
from common_workflows.local import _perform, mediate
from common_workflows.store import Store, rows


def prepare(path: Path) -> Store:
    wf = Workflow(
        name="root",
        tasks=[
            Task(name="first", commands=["true"]),
            Task(name="next", commands=["echo once >> launches"]),
        ],
    )
    (path / "work").mkdir()
    db = Store(path, create=True)
    db.initialize(wf, resolve(wf), {}, None, None, {})
    for _ in range(2):
        row = db.claim()
        assert row
        _perform(db, row)
    return db


def test_duplicate_callbacks_and_recovery(tmp_path):
    db = prepare(tmp_path)
    job = db.claim()
    assert job["state"] == "executable"
    attempt = job["attempt"]
    receipt = tmp_path / "attempts" / attempt / "exit"
    receipt.parent.mkdir(parents=True)
    receipt.write_text("0")
    assert "replay" in reconcile(tmp_path)[0]
    # Fresh Python processes contend for the same write lock and attempt.
    args = [sys.executable, "-m", "common_workflows", "mediate", str(tmp_path), attempt]
    procs = [subprocess.Popen(args, stdout=subprocess.PIPE, text=True) for _ in range(4)]
    results = [p.communicate(timeout=30)[0].strip() for p in procs]
    assert sorted(results) == ["ignored"] * 3 + ["verify"]
    with db.read() as c:
        assert rows(c)["root/first"]["state"] == "verify"
    receipt.write_text("9")
    assert mediate(db, attempt) == "ignored"
    with ThreadPoolExecutor(2) as pool:
        list(pool.map(lambda _: reconcile(tmp_path, apply=True), range(2)))
    report = inspect_run(tmp_path)
    assert report["status"] == "succeeded"
    assert report["steps"]["root/first"]["exit_code"] == 0
    assert (
        sum(e["address"] == "root/next" and e["state"] == "submitting" for e in report["events"])
        == 1
    )
    assert (tmp_path / "work/root/next/launches").read_text() == "once\n"


def test_interrupted_claim_is_never_blindly_relaunched(tmp_path):
    db = prepare(tmp_path)
    with pytest.raises(RuntimeError), db.write() as c:
        c.exec_driver_sql("UPDATE steps SET state='submitting' WHERE address='root/first'")
        raise RuntimeError("rollback before commit")
    assert "pending executable" in reconcile(tmp_path)[0]
    job = db.claim()
    assert "unresolved submitting" in reconcile(tmp_path, apply=True)[0]
    assert not (tmp_path / "attempts").exists()
    reconcile(tmp_path, apply=True, fail_attempt=job["attempt"])
    assert inspect_run(tmp_path)["status"] == "failed"


def test_replay_receipt_after_lost_callback(tmp_path):
    db = prepare(tmp_path)
    job = db.claim()
    receipt = tmp_path / "attempts" / job["attempt"] / "exit"
    receipt.parent.mkdir(parents=True)
    receipt.write_text("17")
    reconcile(tmp_path, apply=True)
    assert inspect_run(tmp_path)["steps"]["root/first"]["exit_code"] == 17


@pytest.mark.parametrize("command,code", [("exit 42", 42), ("false | true", 1), ("true", 0)])
def test_payload_and_file_failure_are_distinct(tmp_path, command, code):
    wf = Workflow(
        name="r",
        tasks=[
            Task(
                name="x",
                commands=["echo partial > result", command],
                outputs=[Output(path="result", contains="done")],
            ),
            Task(name="y", commands=["echo bad"]),
        ],
    )
    run = conduct(wf, directory=tmp_path / "dir with ' quote")
    assert run.status == "failed"
    data = inspect_run(run.directory)["steps"]
    row = data["r/x"]
    assert row["exit_code"] == code and row["state"] == "failed"
    assert data["r/y"]["state"] == "skipped"
    base = run.directory / "attempts" / row["attempt"]
    assert (base / "exit").read_text().strip() == str(code)
    assert not (base / "stderr").read_text()
    if code == 0:
        assert "missing text" in row["detail"]


def test_partial_producer_is_ineligible(tmp_path):
    wf = Workflow(
        name="r",
        failure="continue",
        success="none",
        tasks=[
            Task(name="x", commands=["touch partial", "exit 1"], outputs=[Output(path="partial")]),
            Task(name="y", inputs=[Input(source="partial", producer="r/x")], commands=["echo bad"]),
        ],
    )
    run = conduct(wf, directory=tmp_path / "r")
    assert run.status == "succeeded"
    assert "Producer" in inspect_run(run.directory)["steps"]["r/y"]["detail"]


def test_timeout(tmp_path):
    wf = Workflow(
        name="root",
        tasks=[Task(name="slow", scheduler=BashScheduler(wallclock=1), commands=["sleep 10"])],
    )
    run = conduct(wf, directory=tmp_path / "r")
    assert run.status == "failed"
    assert "wallclock" in inspect_run(run.directory)["steps"]["root/slow"]["detail"]


def test_cancellation_terminates_process_group(tmp_path):
    path = tmp_path / "r"
    wf = Workflow(
        name="r",
        tasks=[
            Task(name="slow", commands=["touch started", "sleep 20"]),
            Task(name="next", commands=["exit 1"]),
        ],
    )
    with ThreadPoolExecutor(1) as pool:
        future = pool.submit(conduct, wf, directory=path)
        for _ in range(100):
            if (path / "work/r/slow/started").exists():
                break
            time.sleep(0.05)
        assert cancel(path).status in {"cancelling", "cancelled"}
        assert future.result(timeout=5).status == "cancelled"
    assert not (path / "work/r/next").exists()


@pytest.mark.parametrize("commit", [False, True])
def test_process_death_at_dispatch_boundary(tmp_path, commit):
    """Exit without connection cleanup on either side of the dispatch commit."""
    db = prepare(tmp_path)
    action = """
import os
import sys
from pathlib import Path
from common_workflows.store import Store, update

db=Store(Path(sys.argv[1]))
if sys.argv[2]=='True':
    assert db.claim()['state']=='executable'
    os._exit(23)
with db.write() as c:
    update(c,'root/first','submitting')
    os._exit(23)
"""
    child = subprocess.run(
        [sys.executable, "-c", action, str(tmp_path), str(commit)], check=False, timeout=30
    )
    assert child.returncode == 23
    with db.read() as c:
        assert rows(c)["root/first"]["state"] == ("submitting" if commit else "executable")
    reconcile(tmp_path, apply=True)
    if commit:
        assert not (tmp_path / "attempts").exists()
        assert "unresolved" in reconcile(tmp_path)[0]
    else:
        assert inspect_run(tmp_path)["status"] == "succeeded"
        assert (tmp_path / "work/root/next/launches").read_text() == "once\n"


def test_database_settings_and_revision(tmp_path):
    db = prepare(tmp_path)
    with db.read() as c:
        assert c.exec_driver_sql("PRAGMA journal_mode").scalar_one() == "wal"
        assert (
            c.exec_driver_sql("SELECT version_num FROM alembic_version").scalar_one()
            == "attempt_binding_6"
        )
        assert c.exec_driver_sql("PRAGMA integrity_check").scalar_one() == "ok"
