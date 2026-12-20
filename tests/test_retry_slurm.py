"""Selective retries through fake Slurm commands and real Bash receipts."""

import json
import os
import subprocess
from pathlib import Path

import pytest

import common_workflows as cw
from common_workflows import slurm


def launch(site, job, index=None):
    env = os.environ.copy()
    if index is not None:
        env["SLURM_ARRAY_TASK_ID"] = str(index)
    script = (site / f"{job}.script").read_text()
    return subprocess.run(["bash", script], env=env, timeout=10, check=False).returncode


def test_only_failed_element_is_resubmitted(site):
    shared = site / "shared"
    group = cw.Workflow(
        name="samples",
        mode="parallel",
        scheduler=cw.SlurmScheduler(),
        tasks=[
            cw.Task(name="good", commands=["echo 2 > value"], outputs=[cw.Output(path="value")]),
            cw.Task(
                name="bad",
                commands=["echo 3 > dump", "exit 17"],
                checkpoints={"save": cw.Output(path="dump")},
                outputs=[cw.Output(path="value")],
                retry=cw.Retry(
                    max_attempts=2,
                    commands=["cat seed > value"],
                    inputs=[cw.CheckpointInput(checkpoint="save", destination="seed")],
                    scheduler=cw.SlurmScheduler(cpus_per_task=2),
                ),
            ),
        ],
    )
    workflow = cw.Workflow(
        name="run",
        tasks=[
            group,
            cw.Task(
                name="reduce",
                scheduler=cw.BashScheduler(),
                inputs=[
                    cw.Input(producer=f"run/samples/{name}", source="value", destination=name)
                    for name in ("good", "bad")
                ],
                commands=["cat good bad >> values"],
            ),
        ],
    )
    directory = site / "db"
    cw.conduct(workflow, directory=directory, shared_directory=shared)
    good, bad = "run/samples/good", "run/samples/bad"
    initial = cw.inspect_run(directory)["steps"]
    index = shared / "batches" / initial[bad]["batch_token"] / "index.json"
    original = index.read_bytes()
    assert [row["address"] for row in json.loads(original)] == [good, bad]
    assert launch(site, 91, 1) == 17
    assert launch(site, 91, 0) == 0
    (site / "history").write_text("91_1|FAILED\n91_0|COMPLETED\n")
    cw.reconcile(directory)
    assert not (site / "92.args").exists()
    cw.reconcile(directory, apply=True)
    after = cw.inspect_run(directory)["steps"]
    assert after["run/reduce"]["state"] == "waiting"
    assert after[good]["attempt"] == initial[good]["attempt"]
    assert after[bad]["attempt"] != initial[bad]["attempt"]
    assert after[bad]["job_id"] == "92"
    args = (site / "92.args").read_text()
    assert "--cpus-per-task=2" in args and "--array" not in args
    # A late receipt for job 91_1 cannot satisfy job 92.
    (shared / "attempts" / initial[bad]["attempt"] / "exit").write_text("0\n")
    (site / "history").write_text("91_1|COMPLETED\n92|COMPLETED\n")
    cw.reconcile(directory, apply=True)
    assert cw.inspect_run(directory)["steps"]["run/reduce"]["state"] == "waiting"
    assert launch(site, 92) == 0
    cw.reconcile(directory, apply=True)
    cw.reconcile(directory, apply=True)
    assert cw.inspect_run(directory)["status"] == "succeeded"
    assert index.read_bytes() == original
    assert not (site / "93.args").exists()
    assert (shared / "work/run/reduce/values").read_text() == "2\n3\n"
    assert len(cw.attempts(directory, good)) == 1
    first, last = cw.attempts(directory, bad)
    assert (first["job_id"], last["job_id"]) == ("91_1", "92")
    assert Path(first["workspace"]) == shared / "attempts" / first["attempt"] / "work"
    assert (Path(first["workspace"]) / "dump").read_text() == "3\n"
    assert first["exit_code"] == 17 and last["exit_code"] == 0
    step = next(
        s for s in cw.diagnose(directory, attempt=first["attempt"]).steps if s.address == bad
    )
    assert step.job_id == "91_1" and step.scheduler_state == "FAILED"


def submit(site, on=None):
    task = cw.Task(name="solve", commands=["true"], retry=cw.Retry(max_attempts=2, on=on))
    workflow = cw.Workflow(name="run", scheduler=cw.SlurmScheduler(), tasks=[task])
    return cw.conduct(workflow, directory=site / "db", shared_directory=site / "shared")


def test_cancelling_retry_does_not_resubmit(site):
    run = submit(site)
    (site / "history").write_text("91|NODE_FAIL\n")
    cw.reconcile(run.directory, apply=True)
    assert (site / "92.args").exists()
    assert cw.cancel(run.directory).status == "cancelling"
    assert (site / "cancelled").read_text().strip().endswith(" 92")
    (site / "history").write_text("92|FAILED\n")
    cw.reconcile(run.directory, apply=True)
    assert cw.inspect_run(run.directory)["status"] == "cancelled"
    assert not (site / "93.args").exists()
    with pytest.raises(ValueError):
        cw.retry(run.directory, "run/solve")


def test_unknown_submission_never_retried(site, monkeypatch):
    monkeypatch.setenv("FAULT", "lost")
    with pytest.raises(slurm.SchedulerError):
        submit(site)
    cw.reconcile(site / "db", apply=True)
    assert len(cw.attempts(site / "db", "run/solve")) == 1
    assert not (site / "92.args").exists()
    with pytest.raises(ValueError):
        cw.retry(site / "db", "run/solve")


@pytest.mark.parametrize("scheduler_state,retried", [("PREEMPTED", True), ("TIMEOUT", False)])
def test_explicit_scheduler_selection(site, scheduler_state, retried):
    run = submit(site, cw.RetryOn(scheduler_states=["PREEMPTED"]))
    (site / "history").write_text(f"91|{scheduler_state}\n")
    cw.reconcile(run.directory, apply=True)
    assert (site / "92.args").exists() == retried
    assert len(cw.attempts(run.directory, "run/solve")) == 1 + retried
