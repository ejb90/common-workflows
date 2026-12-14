"""Exercise the real dispatcher and Bash wrappers without contacting a cluster."""

import json
import os
import subprocess
from pathlib import Path

import pytest
from click.testing import CliRunner

from common_workflows import (
    BashScheduler,
    Input,
    Output,
    SlurmScheduler,
    Task,
    Workflow,
    cancel,
    conduct,
    inspect_run,
    load_spec,
    reconcile,
    resume,
    slurm,
)
from common_workflows.cli import main
from common_workflows.local import mediate
from common_workflows.store import Store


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
        "squeue": 'cat "$SITE/queue"',
        "sacct": 'cat "$SITE/history"',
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


def launch(site, job, index=None):
    env = os.environ.copy()
    if index is not None:
        env["SLURM_ARRAY_TASK_ID"] = str(index)
    path = (site / f"{job}.script").read_text()
    subprocess.run(["bash", path], env=env, check=True, timeout=10)


def cases(n=2, **profile):
    return Workflow(
        name="cases",
        mode="parallel",
        scheduler=SlurmScheduler(**profile),
        tasks=[
            Task(
                name=f"case{i}",
                commands=[f"echo {i + 1} > answer"],
                outputs=[Output(path="answer", min_size=1)],
            )
            for i in range(n)
        ],
    )


def test_array_preview_handoff_pause_and_reduction(site):
    shared = site / "shared files"
    directory = site / "local"
    workflow = Workflow(
        name="study",
        tasks=[
            cases(array_parallelism=1),
            Task(
                name="sum",
                scheduler=SlurmScheduler(),
                inputs=[
                    Input(producer=f"study/cases/case{i}", source="answer", destination=f"in{i}")
                    for i in range(2)
                ],
                commands=["read -r a < in0", "read -r b < in1", "echo $((a+b)) > total"],
                outputs=[Output(path="total", contains="3")],
            ),
        ],
    )
    run = conduct(
        workflow, directory=directory, shared_directory=shared, jobs=1, stop_after="study/cases"
    )
    assert run.status == "running"
    assert (directory / "run.sqlite").is_file() and not (shared / "run.sqlite").exists()
    assert "--array=0-1%1" in (site / "91.args").read_text()
    first = "study/cases/case0"
    second = "study/cases/case1"
    states = inspect_run(directory)["steps"]
    assert states[first]["job_id"] == "91_0"
    assert states[second]["job_id"] == "91_1"
    assert states[first]["array_index"] == 0
    index = json.loads(
        (shared / "batches" / states[first]["batch_token"] / "index.json").read_text()
    )
    assert [r["attempt"] for r in index] == [states[first]["attempt"], states[second]["attempt"]]
    launch(site, 91, 1)
    (site / "queue").write_text("91_0|RUNNING\n")
    (site / "history").write_text("91_1|COMPLETED\n")
    before = inspect_run(directory)
    reconcile(directory)
    assert inspect_run(directory) == before
    reconcile(directory, apply=True)
    states = inspect_run(directory)["steps"]
    assert states[first]["state"] == "running"
    assert states[second]["state"] == "succeeded"
    assert states["study/sum"]["state"] == "waiting"
    launch(site, 91, 0)
    with pytest.raises(ValueError, match="reconcile"):
        mediate(Store(directory), states[first]["attempt"])
    (site / "queue").write_text("")
    assert "unresolved" in reconcile(directory, apply=True)[0]
    assert inspect_run(directory)["status"] == "running"
    (site / "history").write_text("91_0|COMPLETED\n91_1|COMPLETED\n")
    reconcile(directory, apply=True)
    assert inspect_run(directory)["status"] == "paused"
    assert resume(directory).status == "running"
    assert "--array" not in (site / "92.args").read_text()
    launch(site, 92)
    (site / "history").write_text("92|COMPLETED\n")
    reconcile(directory, apply=True)
    reconcile(directory, apply=True)
    assert inspect_run(directory)["status"] == "succeeded"
    assert (shared / "work/study/sum/total").read_text() == "3\n"
    assert not (site / "93.args").exists()


def test_split_and_max_parallel(site):
    wf = cases(5, max_array_size=2).model_copy(update={"max_parallel": 3})
    run = conduct(wf, directory=site / "db", shared_directory=site / "shared")
    steps = inspect_run(run.directory)["steps"]
    assert [r["job_id"] for r in list(steps.values())[1:]] == ["91_0", "91_1", "92", None, None]
    launch(site, 91, 0)
    launch(site, 91, 1)
    (site / "history").write_text("91_0|COMPLETED\n91_1|COMPLETED\n")
    reconcile(run.directory, apply=True)
    assert "--array=0-1" in (site / "93.args").read_text()
    assert not (site / "94.args").exists()


def test_cancellation_stays_pending_until_confirmed(site):
    run = conduct(cases(), directory=site / "db", shared_directory=site / "shared")
    assert cancel(run.directory).status == "cancelling"
    token = inspect_run(run.directory)["steps"]["cases/case0"]["batch_token"]
    assert (site / "cancelled").read_text().splitlines() == [f"--ctld --name={token} 91"]
    (site / "history").write_text("91_0|CANCELLED by 123\n")
    reconcile(run.directory, apply=True)
    assert inspect_run(run.directory)["status"] == "cancelling"
    (site / "history").write_text("91_1|CANCELLED\n")
    reconcile(run.directory, apply=True)
    assert inspect_run(run.directory)["status"] == "cancelled"


def test_timeout_overrides_zero_receipt_and_stops_admission(site):
    wf = cases(3).model_copy(update={"max_parallel": 2})
    run = conduct(wf, directory=site / "db", shared_directory=site / "shared")
    launch(site, 91, 0)
    (site / "history").write_text("91_0|TIMEOUT\n91_1|NODE_FAIL\n")
    reconcile(run.directory, apply=True)
    report = inspect_run(run.directory)
    assert report["status"] == "failed"
    assert report["steps"]["cases/case0"]["exit_code"] == 0
    assert report["steps"]["cases/case0"]["scheduler_state"] == "TIMEOUT"
    assert report["steps"]["cases/case2"]["state"] == "skipped"
    assert not (site / "92.args").exists()


def test_lost_acknowledgement_is_never_retried(site, monkeypatch):
    monkeypatch.setenv("FAULT", "lost")
    directory = site / "db"
    with pytest.raises(slurm.SchedulerError, match="Unconfirmed"):
        conduct(cases(), directory=directory, shared_directory=site / "shared")
    assert "unresolved" in reconcile(directory, apply=True)[0]
    assert not (site / "92.args").exists()
    assert inspect_run(directory)["steps"]["cases/case0"]["state"] == "submitting"


def test_rejected_array_fails_all_elements(site, monkeypatch):
    monkeypatch.setenv("FAULT", "reject")
    run = conduct(cases(), directory=site / "db", shared_directory=site / "shared")
    assert run.status == "failed"
    assert all(r["state"] == "failed" for r in inspect_run(run.directory)["steps"].values())


def test_accounting_alone_cannot_prove_success(site):
    run = conduct(cases(1), directory=site / "db", shared_directory=site / "shared")
    (site / "history").write_text("91|COMPLETED\n")
    assert "unresolved" in reconcile(run.directory, apply=True)[0]
    assert inspect_run(run.directory)["status"] == "running"
    attempt = inspect_run(run.directory)["steps"]["cases/case0"]["attempt"]
    reconcile(run.directory, apply=True, fail_attempt=attempt)
    assert inspect_run(run.directory)["status"] == "failed"


def test_shared_directory_preflight(site, monkeypatch):
    local = site / "db"
    with pytest.raises(ValueError, match="shared_directory"):
        conduct(cases(), directory=local)
    with pytest.raises(ValueError, match="separate"):
        conduct(cases(), directory=local, shared_directory=local / "work")
    assert not local.exists()
    (site / "bin/sacct").unlink()
    monkeypatch.setenv("PATH", str(site / "bin") + ":/bin")
    with pytest.raises(slurm.SchedulerError, match="sacct"):
        conduct(cases(), directory=local, shared_directory=site / "shared")
    assert not local.exists()


def test_lost_mount_prevents_mutation(site):
    run = conduct(cases(), directory=site / "db", shared_directory=site / "shared")
    (site / "shared/.run-id").write_text("different")
    with pytest.raises(ValueError, match="different"):
        reconcile(run.directory, apply=True)


def test_cli_dry_run_and_handoff(site):
    spec = site / "input.yaml"
    spec.write_text("""workflow:
  name: demo
  scheduler: {backend: slurm, nodes: 2, ntasks: 8}
  tasks: [{name: one, commands: ["echo hello"]}]
""")
    runner = CliRunner()
    args = ["conduct", str(spec)]
    preview = runner.invoke(main, [*args, "--dry-run"])
    assert preview.exit_code == 0, preview.output
    assert "--ntasks-per-node=4" in json.loads(preview.output)["slurm"]["demo/one"]["sbatch_args"]
    assert not (site / "91.args").exists()
    result = runner.invoke(
        main, [*args, "--directory", str(site / "db"), "--shared-directory", str(site / "shared")]
    )
    assert result.exit_code == 0, result.output
    assert "Slurm 91" in result.output
    assert "--ntasks-per-node=4" in (site / "91.args").read_text()


def test_explicit_local_consumer(site):
    wf = Workflow(
        name="study",
        tasks=[
            cases(1),
            Task(
                name="report",
                scheduler=BashScheduler(),
                inputs=[Input(source="answer", producer="study/cases/case0")],
                commands=["cat answer > final"],
            ),
        ],
    )
    run = conduct(wf, directory=site / "db", shared_directory=site / "shared")
    launch(site, 91)
    (site / "history").write_text("91|COMPLETED\n")
    reconcile(run.directory, apply=True)
    assert inspect_run(run.directory)["status"] == "succeeded"
    assert (site / "shared/work/study/report/final").read_text() == "1\n"


def test_documented_example(site):
    path = Path(__file__).resolve().parents[1] / "examples/slurm.yaml"
    wf, origins = load_spec(path)
    preview = CliRunner().invoke(main, ["conduct", str(path), "--dry-run"])
    assert json.loads(preview.output)["array_candidates"] == [
        {
            "addresses": ["study/samples/first", "study/samples/second", "study/samples/third"],
            "argument": "--array=0-2%2",
        }
    ]
    directory = site / "run"
    shared = site / "shared"
    conduct(wf, directory=directory, shared_directory=shared, origins=origins)
    assert "--array=0-2%2" in (site / "91.args").read_text()
    for i in (2, 0, 1):
        launch(site, 91, i)
    (site / "history").write_text("91_2|COMPLETED\n91_0|COMPLETED\n91_1|COMPLETED\n")
    reconcile(directory, apply=True)
    launch(site, 92)
    (site / "history").write_text("92|COMPLETED\n")
    reconcile(directory, apply=True)
    assert inspect_run(directory)["status"] == "succeeded"
    assert (shared / "work/study/total/total.txt").read_text() == "540\n"


def test_cancel_during_submission_tracks_late_receipt(site, monkeypatch):
    directory = site / "db"
    original = slurm.submit

    def race(*args):
        job = original(*args)
        assert cancel(directory).status == "cancelling"
        return job

    monkeypatch.setattr(slurm, "submit", race)
    run = conduct(cases(), directory=directory, shared_directory=site / "shared")
    assert run.status == "cancelling"
    assert (site / "cancelled").read_text().strip().endswith(" 91")
    (site / "history").write_text("91_0|CANCELLED\n91_1|CANCELLED\n")
    reconcile(directory, apply=True)
    assert inspect_run(directory)["status"] == "cancelled"


def test_success_requires_output_verification(site):
    run = conduct(cases(1), directory=site / "db", shared_directory=site / "shared")
    launch(site, 91)
    (site / "shared/work/cases/case0/answer").write_text("")
    (site / "history").write_text("91|COMPLETED\n")
    reconcile(run.directory, apply=True)
    report = inspect_run(run.directory)
    assert report["status"] == "failed"
    assert report["steps"]["cases/case0"]["exit_code"] == 0
