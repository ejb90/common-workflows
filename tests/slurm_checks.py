"""Extra scheduler checks collected explicitly by the Docker launcher only."""

import json
import subprocess
import time
from pathlib import Path

import pytest

import common_workflows as cw

pytestmark = pytest.mark.usefixtures("isolated_slurm")


def command(*args):
    return subprocess.check_output(args, text=True, timeout=10).strip()


def test_documented_example(backend):
    workflow, _ = cw.load_spec(Path("examples/slurm.yaml"))
    backend.run(workflow)
    assert (backend.work() / "study/total/total.txt").read_text().strip() == "540"


def test_split_throttle_and_accounting_after_purge(backend):
    profile = cw.SlurmScheduler(max_array_size=2, array_parallelism=1, wallclock=120)
    split = cw.Workflow(
        name="split",
        mode="parallel",
        scheduler=profile,
        tasks=[
            cw.Task(name=f"t{i}", commands=['echo "$SLURM_ARRAY_TASK_ID" > index', "sleep 2"])
            for i in range(4)
        ],
    )
    run = backend.submit(split)
    shared = backend.work().parent
    ids = {
        row["job_id"] for row in cw.inspect_run(run.directory)["steps"].values() if row["job_id"]
    }
    assert len(ids) == 4
    # Wait until the controller purges the jobs so reconciliation must consult sacct.
    deadline = time.monotonic() + 60
    while ids.intersection(
        command("squeue", "-ah", "--states=all", "--array", "-o", "%i").splitlines()
    ):
        if time.monotonic() >= deadline:
            raise TimeoutError("Array jobs still in controller")
        time.sleep(1)
    print("Controller purged arrays, checking accounting")
    steps = backend.settle(run.directory)
    report = cw.diagnose(run.directory, refresh=True)
    for task in report.steps[1:]:
        obs = task.observations["sacct"]
        assert obs["availability"] == "available", obs
        assert obs["allocation"]["job_id"] == task.job_id
        assert obs["allocation"]["exit"] == {"status": 0, "signal": 0}
        assert any(s["job_id"] == f"{task.job_id}.batch" for s in obs["steps"])
    assert cw.inspect_run(run.directory)["steps"] == steps
    maps = sorted(shared.glob("batches/*/index.json"))
    assert len(maps) == 2
    for path in maps:
        entries = json.loads(path.read_text())
        assert len(entries) == 2
        print(path, entries)
        allocation = steps[entries[0]["address"]]["job_id"].split("_")[0]
        times = command("sacct", "-X", "--array", "-nP", "-j", allocation, "-o", "Start,End")
        first, second = sorted(line.split("|") for line in times.splitlines())
        assert first[1] <= second[0], times
        for i, entry in enumerate(entries):
            row = steps[entry["address"]]
            assert row["array_index"] == entry["index"] == i
            assert row["attempt"] == entry["attempt"]
            assert row["job_id"].endswith(f"_{i}")
            assert (Path(entry["workdir"]) / "index").read_text().strip() == str(i)


def sleeper():
    return cw.Workflow(
        name="study",
        scheduler=cw.SlurmScheduler(wallclock=60, account="ci", partition="local"),
        tasks=[cw.Task(name="sleep", commands=["sleep 240"])],
    )


def test_running_cancellation(backend):
    run = backend.submit(sleeper())
    deadline = time.monotonic() + 45
    while cw.inspect_run(run.directory)["steps"]["study/sleep"]["state"] != "running":
        if time.monotonic() >= deadline:
            pytest.fail("Cancellation target did not start")
        time.sleep(1)
        cw.reconcile(run.directory, apply=True)
    active = cw.diagnose(run.directory, step="study/sleep", refresh=True).steps[0]
    assert active.observations["scontrol"]["availability"] == "available", active.observations
    assert active.observations["sstat"]["availability"] == "available", active.observations
    assert cw.cancel(run.directory).status == "cancelling"
    steps = backend.settle(run.directory, "cancelled")
    assert steps["study/sleep"]["scheduler_state"] == "CANCELLED"


def test_wallclock_timeout(backend):
    steps = backend.settle(backend.submit(sleeper()).directory, "failed", limit=150)
    assert steps["study/sleep"]["scheduler_state"] == "TIMEOUT"
