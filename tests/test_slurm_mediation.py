"""Actual end-of-job wrappers and submission-host callbacks against fake Slurm."""

import json
import os
import shlex
import subprocess
import sys
import time
from pathlib import Path

import pytest

import common_workflows as cw
from common_workflows import slurm
from common_workflows.store import Store


def receiver():
    return [sys.executable, "-m", "common_workflows", "mediate-slurm"]


def workflow(*, command=None, first=None, timeout=5, follow_up=8):
    return cw.Workflow(
        name="study",
        scheduler=cw.SlurmScheduler(wallclock=120),
        mediation=cw.SlurmMediation(
            command=receiver() if command is None else command,
            timeout=timeout,
            follow_up=follow_up,
        ),
        tasks=[
            first
            or cw.Task(
                name="solve", commands=["echo 3 > answer"], outputs=[cw.Output(path="answer")]
            ),
            cw.Task(name="reduce", commands=["true"]),
        ],
    )


def submit(site, **kwargs):
    return cw.conduct(
        workflow(**kwargs),
        directory=site / "owner's db",
        shared_directory=site / "shared files",
    )


def launch(site, job, index=None):
    env = os.environ.copy()
    if index is not None:
        env["SLURM_ARRAY_TASK_ID"] = str(index)
    result = subprocess.run(
        ["bash", (site / f"{job}.script").read_text()],
        env=env,
        timeout=12,
        check=False,
    )
    return result.returncode


def wait_for(run, step, target):
    deadline = time.monotonic() + 15
    while True:
        report = cw.inspect_run(run.directory)
        if report["steps"][step]["state"] == target:
            return report["steps"][step]
        if time.monotonic() > deadline:
            pytest.fail(f"Expected {step} {target}, got {report['steps'][step]}")
        time.sleep(0.1)


def notification(run, attempt):
    return {
        "version": 1,
        "directory": str(run.directory),
        "run_id": run.id,
        "attempt": attempt,
    }


def notify(message):
    return subprocess.run(
        receiver(),
        input=json.dumps(message) + "\n",
        text=True,
        timeout=8,
        capture_output=True,
        check=False,
    )


def test_end_of_job_waits_for_accounting_then_dispatches_once(site):
    run = submit(site)
    (site / "queue").write_text("91|RUNNING\n")
    assert launch(site, 91) == 0
    first = wait_for(run, "study/solve", "running")
    # The callback has returned and the launcher is gone. The receipt alone
    # cannot establish success while the allocation is still running.
    assert not (site / "92.args").exists()
    duplicate = notify(notification(run, first["attempt"]))
    assert duplicate.returncode == 0, duplicate.stderr
    (site / "queue").write_text("")
    (site / "history").write_text("91|COMPLETED\n")
    assert wait_for(run, "study/reduce", "submitted")["job_id"] == "92"
    assert launch(site, 92) == 0
    (site / "history").write_text("91|COMPLETED\n92|COMPLETED\n")
    wait_for(run, "study", "succeeded")
    assert not (site / "93.args").exists()
    assert not (site / "shared files/run.sqlite").exists()


def test_mediation_polls_slurm_while_local_work_is_running(site):
    release = site / "release local task"
    cases = cw.Workflow(
        name="cases",
        mode="parallel",
        tasks=[
            cw.Workflow(
                name="branch",
                tasks=[
                    cw.Task(name="first", commands=["true"]),
                    cw.Task(
                        name="local",
                        scheduler=cw.BashScheduler(),
                        commands=[
                            f"while [[ ! -f {shlex.quote(str(release))} ]]; do sleep 0.1; done"
                        ],
                    ),
                ],
            ),
            cw.Task(name="second", commands=["true"]),
        ],
    )
    run = cw.conduct(
        workflow(first=cases),
        directory=site / "db",
        shared_directory=site / "shared",
        jobs=1,
    )
    first = wait_for(run, "study/cases/branch/first", "submitted")["job_id"]
    second = wait_for(run, "study/cases/second", "submitted")["job_id"]
    # The second job sends its callback before terminal evidence is visible.
    (site / "queue").write_text(f"{second}|RUNNING\n")
    assert launch(site, second) == 0
    wait_for(run, "study/cases/second", "running")
    try:
        (site / "history").write_text(f"{first}|COMPLETED\n")
        assert launch(site, first) == 0
        wait_for(run, "study/cases/branch/local", "running")
        # The local job stays blocked while accounting becomes visible.
        (site / "history").write_text(f"{first}|COMPLETED\n{second}|COMPLETED\n")
        (site / "queue").write_text("")
        wait_for(run, "study/cases/second", "verify")
        steps = cw.inspect_run(run.directory)["steps"]
        assert steps["study/cases/branch/local"]["state"] == "running"
        assert steps["study/reduce"]["state"] == "waiting"
    finally:
        release.touch()

    reduce = wait_for(run, "study/reduce", "submitted")["job_id"]
    assert launch(site, reduce) == 0
    with (site / "history").open("a") as history:
        history.write(f"{reduce}|COMPLETED\n")
    wait_for(run, "study", "succeeded")
    assert len(list(site.glob("*.args"))) == 3
    store = Store(run.directory)
    deadline = time.monotonic() + 10
    while True:
        with store.claim_lock("mediation-worker", wait=False) as available:
            if available:
                break
        if time.monotonic() >= deadline:
            pytest.fail("Mediation worker kept its lease after the workflow finished")
        time.sleep(0.1)


def test_callback_argv_and_receipt_precede_notification(site):
    script = site / "capture notification.py"
    script.write_text("""import json, sys
from pathlib import Path
root = Path(__file__).parent
message = json.load(sys.stdin)
receipt = root / "shared files" / "attempts" / message["attempt"] / "exit"
assert receipt.read_text() == "17\\n"
(root / "captured").write_text(json.dumps([message,sys.argv[1:]]))
sys.exit(49)
""")
    args = ["a 'quote'", "$(exit 9)", "a b"]
    run = submit(
        site,
        command=[sys.executable, str(script), *args],
        first=cw.Task(name="solve", commands=["exit 17"]),
    )
    attempt = cw.inspect_run(run.directory)["steps"]["study/solve"]["attempt"]
    assert launch(site, 91) == 17
    assert json.loads((site / "captured").read_text()) == [notification(run, attempt), args]
    log = (site / "shared files/attempts" / attempt / "callback.log").read_text()
    assert "49" in log and "reconcile --apply" in log
    (site / "history").write_text("91|FAILED\n")
    cw.reconcile(run.directory, apply=True)
    report = cw.inspect_run(run.directory)
    assert report["steps"]["study/solve"]["exit_code"] == 17
    assert report["status"] == "failed"
    assert not (site / "92.args").exists()


def test_callback_timeout_preserves_success_and_manual_recovery(site):
    run = submit(site, command=["sleep", "30"], timeout=1)
    attempt = cw.inspect_run(run.directory)["steps"]["study/solve"]["attempt"]
    assert launch(site, 91) == 0
    log = (site / "shared files/attempts" / attempt / "callback.log").read_text()
    assert "timed out" in log and "reconcile --apply" in log
    (site / "history").write_text("91|COMPLETED\n")
    cw.reconcile(run.directory, apply=True)
    assert cw.inspect_run(run.directory)["steps"]["study/reduce"]["job_id"] == "92"


def test_receiver_rejects_wrong_run_and_missing_receipt(site):
    run = submit(site)
    step = cw.inspect_run(run.directory)["steps"]["study/solve"]
    message = notification(run, step["attempt"])
    (site / "history").write_text("91|COMPLETED\n")
    assert notify(message).returncode != 0
    receipt = site / "shared files/attempts" / step["attempt"] / "exit"
    receipt.write_text("0\n")
    assert notify(dict(message, run_id="a" * 32)).returncode != 0
    assert notify(dict(message, version=2)).returncode != 0
    assert cw.inspect_run(run.directory)["steps"]["study/solve"]["state"] == "submitted"
    assert not (site / "92.args").exists()


def test_array_reverse_completion_and_duplicate_receipts(site):
    cases = cw.Workflow(
        name="cases",
        mode="parallel",
        tasks=[
            cw.Task(name="a", commands=["true"]),
            cw.Task(name="b", commands=["true"]),
        ],
    )
    run = submit(site, first=cases)
    assert launch(site, 91, 1) == 0
    (site / "history").write_text("91_1|COMPLETED\n")
    wait_for(run, "study/cases/b", "succeeded")
    assert not (site / "92.args").exists()
    assert launch(site, 91, 0) == 0
    (site / "history").write_text("91_1|COMPLETED\n91_0|COMPLETED\n")
    assert wait_for(run, "study/reduce", "submitted")["job_id"] == "92"
    assert launch(site, 91, 1) == 75
    assert not (site / "93.args").exists()


def test_callback_observes_retry_and_ignores_retired_attempt(site):
    run = submit(
        site,
        first=cw.Task(
            name="solve", commands=["exit 75"], retry=cw.Retry(max_attempts=2, commands=["true"])
        ),
    )
    attempt = cw.inspect_run(run.directory)["steps"]["study/solve"]["attempt"]
    assert launch(site, 91) == 75
    (site / "history").write_text("91|FAILED\n")
    wait_for_job(run, "study/solve", "92")
    assert notify(notification(run, attempt)).returncode == 0
    assert not (site / "93.args").exists()
    assert launch(site, 92) == 0
    (site / "history").write_text("91|FAILED\n92|COMPLETED\n")
    assert wait_for(run, "study/reduce", "submitted")["job_id"] == "93"
    assert not (site / "94.args").exists()


def wait_for_job(run, step, job):
    deadline = time.monotonic() + 15
    while cw.inspect_run(run.directory)["steps"][step]["job_id"] != job:
        assert time.monotonic() < deadline
        time.sleep(0.1)


@pytest.mark.parametrize("failure", ["TIMEOUT", "NODE_FAIL", "CANCELLED"])
def test_terminal_failure_overrides_zero_receipt(site, failure):
    run = submit(site)
    if failure == "CANCELLED":
        cw.cancel(run.directory)
    assert launch(site, 91) == 0
    (site / "history").write_text(f"91|{failure}\n")
    wait_for(run, "study", "cancelled" if failure == "CANCELLED" else "failed")
    assert not (site / "92.args").exists()


def test_lost_sbatch_acknowledgement_does_not_trigger_resubmission(site, monkeypatch):
    monkeypatch.setenv("FAULT", "lost")
    with pytest.raises(slurm.SchedulerError, match="Unconfirmed"):
        submit(site, follow_up=1)
    monkeypatch.delenv("FAULT")
    assert launch(site, 91) == 0
    (site / "history").write_text("91|COMPLETED\n")
    directory = site / "owner's db"
    assert "unresolved" in cw.reconcile(directory, apply=True)[0]
    assert cw.inspect_run(directory)["steps"]["study/solve"]["state"] == "submitting"
    assert not (site / "92.args").exists()


def test_yaml_mediation_matches_python_definition(tmp_path: Path):
    spec = tmp_path / "study.yaml"
    spec.write_text(f"""
workflow:
  name: study
  scheduler: {{backend: slurm, wallclock: 120}}
  mediation:
    command: {json.dumps(receiver())}
    timeout: 5
    follow_up: 8
  tasks:
    - name: solve
      commands: ["echo 3 > answer"]
      outputs: [{{path: answer}}]
    - name: reduce
      commands: ["true"]
""")
    loaded, _ = cw.load_spec(spec)
    assert loaded == workflow()


def test_successful_receipt_needs_verified_output(site):
    run = submit(
        site, first=cw.Task(name="solve", commands=["true"], outputs=[cw.Output(path="missing")])
    )
    assert launch(site, 91) == 0
    (site / "history").write_text("91|COMPLETED\n")
    wait_for(run, "study", "failed")
    step = cw.inspect_run(run.directory)["steps"]["study/solve"]
    assert step["exit_code"] == 0 and step["state"] == "failed"
    assert not (site / "92.args").exists()


@pytest.mark.parametrize(
    "options",
    [
        {"command": []},
        {"command": [" "]},
        {"command": ["bad\0command"]},
        {"timeout": 0},
        {"follow_up": False},
    ],
)
def test_invalid_callback_configuration(options):
    with pytest.raises(ValueError):
        cw.SlurmMediation.model_validate({"command": receiver(), **options})


def test_notification_requires_root_and_slurm_work(site):
    with pytest.raises(ValueError, match="root"):
        cw.Workflow(name="outer", tasks=[workflow()])
    local = cw.Workflow(
        name="local",
        tasks=[cw.Task(name="work", commands=["true"])],
        mediation=cw.SlurmMediation(command=receiver()),
    )
    with pytest.raises(ValueError, match="Slurm"):
        cw.conduct(local, directory=site / "db")
    assert not (site / "db").exists()


def test_default_manual_mode_cannot_be_activated_by_a_notice(site):
    manual = workflow().model_copy(update={"mediation": None})
    run = cw.conduct(manual, directory=site / "db", shared_directory=site / "shared files")
    assert launch(site, 91) == 0
    attempt = cw.inspect_run(run.directory)["steps"]["study/solve"]["attempt"]
    assert not (site / "shared files/attempts" / attempt / "callback.log").exists()
    (site / "history").write_text("91|COMPLETED\n")
    assert notify(notification(run, attempt)).returncode != 0
    assert not (site / "92.args").exists()


def test_follow_up_expires_without_evidence_and_manual_recovery_still_works(site):
    run = submit(site, follow_up=1)
    attempt = cw.inspect_run(run.directory)["steps"]["study/solve"]["attempt"]
    assert launch(site, 91) == 0
    recovery = run.directory / ".recovery"
    log = recovery / "mediation.log"
    deadline = time.monotonic() + 10
    while (recovery / "notices" / attempt).exists() or not log.exists():
        assert time.monotonic() < deadline
        time.sleep(0.1)
    assert attempt in log.read_text() and "reconcile --apply" in log.read_text()
    assert not (site / "92.args").exists()
    assert cw.inspect_run(run.directory)["steps"]["study/solve"]["state"] == "submitted"
    (site / "history").write_text("91|COMPLETED\n")
    cw.reconcile(run.directory, apply=True)
    assert cw.inspect_run(run.directory)["steps"]["study/reduce"]["job_id"] == "92"


def test_receiver_enforces_submission_host(site, monkeypatch):
    from common_workflows import mediation

    run = submit(site)
    attempt = cw.inspect_run(run.directory)["steps"]["study/solve"]["attempt"]
    monkeypatch.setattr(mediation.socket, "gethostname", lambda: "another-host")
    with pytest.raises(ValueError, match="host"):
        mediation.notify(json.dumps(notification(run, attempt)))
    assert not (run.directory / ".recovery/mediation.log").exists()


def test_simultaneous_callbacks_share_one_worker_and_one_successor(site):
    from concurrent.futures import ThreadPoolExecutor

    # Record the calling worker's PID, not the short-lived squeue process.
    (site / "bin/squeue").write_text(
        '#!/bin/bash\necho "$PPID" >> "$SITE/pollers"\ncat "$SITE/queue"\n'
    )
    cases = cw.Workflow(
        name="cases",
        mode="parallel",
        tasks=[cw.Task(name=f"case{i}", commands=["true"]) for i in range(3)],
    )
    run = submit(site, first=cases, timeout=10, follow_up=15)
    (site / "queue").write_text("".join(f"91_{i}|RUNNING\n" for i in range(3)))
    with ThreadPoolExecutor(max_workers=3) as pool:
        assert list(pool.map(lambda i: launch(site, 91, i), range(3))) == [0, 0, 0]
    for i in range(3):
        step = wait_for(run, f"study/cases/case{i}", "running")
        log = site / "shared files/attempts" / step["attempt"] / "callback.log"
        assert log.read_text().strip() == "queued"
    assert not (site / "92.args").exists()
    (site / "history").write_text("".join(f"91_{i}|COMPLETED\n" for i in range(3)))
    (site / "queue").write_text("")
    assert wait_for(run, "study/reduce", "submitted")["job_id"] == "92"
    assert len(set((site / "pollers").read_text().splitlines())) == 1
    assert not (site / "93.args").exists()
