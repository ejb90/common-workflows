"""Scheduler fixtures for the workflow contract suite and injected faults."""

import os
import socket
import subprocess
import time
from dataclasses import dataclass
from pathlib import Path

import pytest

import common_workflows as cw


@pytest.fixture
def site(tmp_path, monkeypatch):
    """Place a controlled Slurm client on PATH. Tests choose when to run each element."""
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    for cmd, script in {
        "sbatch": """
id=$(cat "$SITE/id")
echo $((id+1)) > "$SITE/id"
printf '%s\\n' "$@" > "$SITE/$id.args"
printf '%s' "${!#}" > "$SITE/$id.script"
case "${FAULT-}" in
    reject) echo 'Invalid account' >&2; exit 1 ;;
    lost) echo 'network error' >&2; exit 1 ;;
esac
echo "$id;test"
""",
        "scontrol": 'echo "ClusterName = test"',
        "squeue": 'echo "$*" >> "$SITE/queries"; cat "$SITE/queue"',
        "sacct": 'echo "$*" >> "$SITE/queries"; cat "$SITE/history"',
        "scancel": 'echo "$*" >> "$SITE/cancelled"',
    }.items():
        path = bin_dir / cmd
        path.write_text("#!/bin/bash\nset -eu\n" + script + "\n")
        path.chmod(0o700)
    (tmp_path / "queue").touch()
    (tmp_path / "history").touch()
    (tmp_path / "id").write_text("91")
    monkeypatch.setenv("SITE", str(tmp_path))
    monkeypatch.setenv("PATH", str(bin_dir) + os.pathsep + os.environ["PATH"])
    monkeypatch.delenv("SLURM_ARRAY_TASK_ID", raising=False)
    return tmp_path


@dataclass
class Backend:
    name: str
    root: Path

    def work(self, name="run"):
        return self.root / (name if self.name == "local" else f"{name}-shared") / "work"

    def submit(self, workflow, name="run", **options):
        shared = None
        if self.name != "local":
            shared = self.work(name).parent
            if workflow.scheduler is None:
                workflow = workflow.model_copy(
                    update={"scheduler": cw.SlurmScheduler(wallclock=120)}
                )
        return cw.conduct(workflow, directory=self.root / name, shared_directory=shared, **options)

    def _simulate(self, steps):
        # Use the same sbatch scripts and frozen indices as the real scheduler.
        for row in reversed(list(steps.values())):
            if row["state"] != "submitted":
                continue
            job, _, index = row["job_id"].partition("_")
            env = os.environ.copy()
            if index:
                env["SLURM_ARRAY_TASK_ID"] = index
            script = (self.root / f"{job}.script").read_text()
            result = subprocess.run(["bash", script], env=env, timeout=10, check=False)
            state = "FAILED" if result.returncode else "COMPLETED"
            with (self.root / "history").open("a") as history:
                print(f"{row['job_id']}|{state}", file=history)

    def settle(self, directory, expected="succeeded", limit=90):
        deadline = time.monotonic() + limit
        while True:
            data = cw.inspect_run(directory)
            if data["status"] not in {"running", "cancelling"}:
                assert data["status"] == expected, data
                return data["steps"]
            if time.monotonic() >= deadline:
                pytest.fail(f"Timed out waiting for {expected}: {data}")
            if self.name == "simulated":
                self._simulate(data["steps"])
            elif self.name == "slurm":
                time.sleep(0.5)
            else:
                pytest.fail(f"Local launcher returned with unfinished work: {data}")
            print(cw.reconcile(directory, apply=True))

    def run(self, workflow, *, expected="succeeded", **options):
        return self.settle(self.submit(workflow, **options).directory, expected)


@pytest.fixture(scope="session")
def isolated_slurm():
    if not (
        os.environ.get("CW_TEST_SLURM") == "1"
        and socket.gethostname() == "cwtest"
        and Path("/.dockerenv").is_file()
        and Path("/run/slurm/ready").is_file()
    ):
        pytest.fail("Use bash integration/slurm/run.sh for real Slurm tests")
    config = subprocess.check_output(["scontrol", "show", "config"], text=True, timeout=10)
    assert "ClusterName=cwtest" in config.replace(" ", "").splitlines()


@pytest.fixture(
    params=["slurm"] if os.environ.get("CW_TEST_SLURM") == "1" else ["local", "simulated"]
)
def backend(request, tmp_path):
    if request.param == "simulated":
        request.getfixturevalue("site")
    elif request.param == "slurm":
        request.getfixturevalue("isolated_slurm")
    return Backend(request.param, tmp_path)
