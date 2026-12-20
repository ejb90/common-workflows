"""Exercise the deadline, receipt and reporting through both execution paths."""

import subprocess

import pytest

from common_workflows import (
    BashScheduler,
    PayloadTimeout,
    SlurmScheduler,
    Task,
    Workflow,
    conduct,
    diagnose,
    inspect_run,
    load_spec,
    reconcile,
    resolve,
)


def test_reserve_uses_inherited_effective_wallclock(tmp_path):
    task = Task(name="work", commands=["true"], timeout=PayloadTimeout(reserve=10))
    workflow = Workflow(name="run", scheduler=SlurmScheduler(wallclock=61), tasks=[task])
    step = resolve(workflow)["run/work"]
    assert isinstance(step, Task)
    assert step.timeout_seconds() == 110
    spec = tmp_path / "workflow.yaml"
    spec.write_text(
        """workflow:
  name: run
  scheduler: {backend: slurm, wallclock: "00:01:01"}
  tasks:
    - name: work
      commands: ["true"]
      timeout: {reserve: "00:00:10"}
"""
    )
    loaded, _ = load_spec(spec)
    assert resolve(loaded) == resolve(workflow)
    with pytest.raises(ValueError, match="run/work: timeout reserve requires"):
        resolve(Workflow(name="run", tasks=[task]))
    with pytest.raises(ValueError, match="duration plus grace"):
        resolve(
            Workflow(
                name="run",
                scheduler=BashScheduler(wallclock=15),
                tasks=[Task(name="work", commands=["true"], timeout=PayloadTimeout(duration=10))],
            )
        )


@pytest.mark.parametrize(
    ("command", "code", "detail"),
    [
        ("trap 'exit 0' TERM; while :; do sleep 0.1; done", 124, "payload timeout exceeded"),
        ("trap '' TERM; while :; do sleep 0.1; done", 137, "payload timeout exceeded"),
        ("exit 124", 124, "Bash exited 124"),
    ],
)
def test_local_timeout_receipt(tmp_path, command, code, detail):
    workflow = Workflow(
        name="run",
        tasks=[
            Task(name="work", commands=[command], timeout=PayloadTimeout(duration=1, grace=1)),
            Task(name="next", commands=["true"]),
        ],
    )
    run = conduct(workflow, directory=tmp_path / "db")
    steps = inspect_run(run.directory)["steps"]
    assert run.status == "failed"
    assert steps["run/work"]["exit_code"] == code
    assert steps["run/work"]["detail"] == detail
    assert steps["run/next"]["state"] == "skipped"
    diagnostic = next(step for step in diagnose(run.directory).steps if step.address == "run/work")
    assert diagnostic.reason == (
        "payload_timeout" if detail.startswith("payload") else "nonzero_exit"
    )
    assert diagnostic.paths["timeout"].endswith("/timeout.log")


def test_slurm_payload_timeout_requires_scheduler_evidence(site):
    workflow = Workflow(
        name="run",
        scheduler=SlurmScheduler(wallclock=60),
        tasks=[
            Task(name="work", commands=["sleep 30"], timeout=PayloadTimeout(reserve=59, grace=1))
        ],
    )
    run = conduct(workflow, directory=site / "db", shared_directory=site / "shared")
    script = (site / "91.script").read_text()
    result = subprocess.run(["bash", script], check=False, timeout=10)
    assert result.returncode == 124
    assert "unresolved" in reconcile(run.directory, apply=True)[0]
    (site / "history").write_text("91|FAILED\n")
    reconcile(run.directory, apply=True)
    step = inspect_run(run.directory)["steps"]["run/work"]
    assert step["state"] == "failed"
    assert step["exit_code"] == 124
    assert step["detail"] == "payload timeout exceeded (Slurm FAILED)"
