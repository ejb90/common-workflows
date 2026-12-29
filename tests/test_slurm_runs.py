"""Exercise the real dispatcher and Bash wrappers without contacting a cluster."""

import json
import os
import pwd
import subprocess
from datetime import UTC, datetime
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
    assert (site / "cancelled").read_text().splitlines() == [
        f"--clusters=test --ctld --name={token} 91"
    ]
    (site / "history").write_text("91_0|CANCELLED by 123\n")
    expected = "cases/case0: Slurm 91_0 CANCELLED → cancelled"
    assert expected in reconcile(run.directory)
    assert expected in reconcile(run.directory, apply=True)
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

    def race(*args, **kwargs):
        job = original(*args, **kwargs)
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


def lost_batch(site, monkeypatch, size=1, *, crash=False):
    directory = site / "db"
    with monkeypatch.context() as patch:
        if crash:
            original = slurm.submit

            def interrupt(*args, **kwargs):
                assert original(*args, **kwargs) == "91"
                raise RuntimeError("crash before commit")

            patch.setattr(slurm, "submit", interrupt)
        else:
            patch.setenv("FAULT", "lost")
        with pytest.raises(RuntimeError, match="crash before commit" if crash else "Unconfirmed"):
            conduct(cases(size), directory=directory, shared_directory=site / "shared")
    token = inspect_run(directory)["steps"]["cases/case0"]["batch_token"]
    assert f"--job-name={token}" in (site / "91.args").read_text()
    assert "--clusters=test" in (site / "91.args").read_text()
    return directory, token


def candidate(token, job="91", *, live=False, user=None, submitted=None):
    user = user or pwd.getpwuid(os.getuid()).pw_name
    submitted = submitted or datetime.now(UTC).strftime("%Y-%m-%dT%H:%M:%S")
    return f"{job}|{token}|{user}|{submitted}" + ("\n" if live else "|test\n")


def test_adopt_crashed_singleton_cli(site, monkeypatch):
    directory, token = lost_batch(site, monkeypatch, crash=True)
    runner = CliRunner()
    args = ["reconcile", str(directory), "--adopt-batch", token]
    history = site / "history"
    history.write_text(candidate(token))
    shared = site / "shared"

    def snapshot():
        return {
            path: (path.stat().st_mtime_ns, path.read_bytes())
            for path in [directory / "run.sqlite", *shared.rglob("*")]
            if path.is_file()
        }

    before = snapshot()
    preview = runner.invoke(main, args)
    assert preview.exit_code == 0, preview.output
    for field in ("91", "test", pwd.getpwuid(os.getuid()).pw_name):
        assert field in preview.output
    assert snapshot() == before
    for invalid in (["--apply"], ["--job-id", "91", "--apply", "--fail-attempt", "bad"]):
        assert runner.invoke(main, [*args, *invalid]).exit_code != 0
    apply = [*args, "--job-id", "91", "--apply"]
    history.write_text(candidate(token, "92"))
    assert runner.invoke(main, apply).exit_code != 0
    assert inspect_run(directory)["steps"]["cases/case0"]["job_id"] is None
    history.write_text(candidate(token))
    result = runner.invoke(main, apply)
    assert result.exit_code == 0, result.output
    after = inspect_run(directory)
    assert after["steps"]["cases/case0"]["job_id"] == "91"
    assert after["steps"]["cases/case0"]["state"] == "submitted"
    assert any(e["state"] == "adopted" for e in after["events"])
    assert runner.invoke(main, apply).exit_code == 0
    assert inspect_run(directory) == after
    history.write_text("91|COMPLETED\n")
    assert "unresolved" in reconcile(directory, apply=True)[0]
    launch(site, 91)
    (shared / "work/cases/case0/answer").write_text("")
    reconcile(directory, apply=True)
    assert inspect_run(directory)["status"] == "failed"
    assert not (site / "92.args").exists()


def test_adopt_split_array_only_when_complete(site, monkeypatch):
    directory, token = lost_batch(site, monkeypatch, 2)
    before = inspect_run(directory)["steps"]
    index = site / "shared/batches" / token / "index.json"
    frozen = index.read_bytes()
    launch(site, 91, 1)
    (site / "queue").write_text(candidate(token, "91_0", live=True))
    history = site / "history"
    history.write_text(candidate(token, "91_1.batch"))
    assert "unresolved" in " ".join(reconcile(directory, adopt_batch=token)).lower()
    history.write_text(candidate(token, "91_1.batch") + candidate(token, "91_1"))
    reconcile(directory, adopt_batch=token, job_id="91", apply=True)
    rows = inspect_run(directory)["steps"]
    for i in range(2):
        address = f"cases/case{i}"
        assert rows[address]["attempt"] == before[address]["attempt"]
        assert rows[address]["job_id"] == f"91_{i}"
        assert rows[address]["state"] == "submitted"
    assert index.read_bytes() == frozen
    launch(site, 91, 0)
    (site / "queue").write_text("")
    history.write_text("91_1|COMPLETED\n91_0|COMPLETED\n")
    reconcile(directory, apply=True)
    assert inspect_run(directory)["status"] == "succeeded"
    assert all("--clusters=test" in line for line in (site / "queries").read_text().splitlines())
    assert not (site / "92.args").exists()


@pytest.mark.parametrize(
    "fault", ["none", "ambiguous", "user", "cluster", "time", "name", "array", "offline", "map"]
)
def test_refuse_unproven_allocation(site, monkeypatch, fault):
    directory, token = lost_batch(site, monkeypatch)
    record = candidate(token)
    if fault == "offline":
        (site / "bin/squeue").write_text("#!/bin/bash\nexit 1\n")
    if fault == "map":
        index = site / "shared/batches" / token / "index.json"
        mapping = json.loads(index.read_text())
        mapping[0]["attempt"] = "other"
        index.chmod(0o600)
        index.write_text(json.dumps(mapping))
    (site / "history").write_text(
        {
            "none": "",
            "ambiguous": record + candidate(token, "92"),
            "user": candidate(token, user="somebody_else"),
            "cluster": record.replace("|test\n", "|other\n"),
            "time": candidate(token, submitted="2000-01-01T00:00:00"),
            "name": candidate(token + "-copy"),
            "array": candidate(token, "91_0"),
        }.get(fault, record)
    )
    before = inspect_run(directory)
    with pytest.raises((ValueError, slurm.SchedulerError)):
        reconcile(directory, adopt_batch=token, job_id="91", apply=True)
    assert inspect_run(directory) == before
    assert not (site / "92.args").exists()


@pytest.mark.parametrize("during", [False, True])
def test_adopt_cancelled_batch(site, monkeypatch, during):
    directory, token = lost_batch(site, monkeypatch)
    (site / "history").write_text(candidate(token))
    if during:
        original = slurm.find_allocation

        def race(*args, **kwargs):
            job = original(*args, **kwargs)
            assert cancel(directory).status == "cancelling"
            return job

        monkeypatch.setattr(slurm, "find_allocation", race)
    else:
        assert cancel(directory).status == "cancelling"
    reconcile(directory, adopt_batch=token, job_id="91", apply=True)
    assert (site / "cancelled").read_text().splitlines() == [
        f"--clusters=test --ctld --name={token} 91"
    ]
    (site / "history").write_text("91|CANCELLED\n")
    reconcile(directory, apply=True)
    assert inspect_run(directory)["status"] == "cancelled"


def test_adopt_requires_original_submission_identity(site, monkeypatch):
    directory, token = lost_batch(site, monkeypatch)
    with Store(directory).write() as c:
        c.exec_driver_sql(
            "DELETE FROM event_evidence WHERE seq IN (SELECT seq FROM events "
            "WHERE state='submission_identity')"
        )
    before = inspect_run(directory)
    (site / "history").write_text(candidate(token))
    with pytest.raises(ValueError, match="identity"):
        reconcile(directory, adopt_batch=token, job_id="91", apply=True)
    assert inspect_run(directory) == before


def test_adopt_refuses_partially_failed_batch(site, monkeypatch):
    directory, token = lost_batch(site, monkeypatch, 2)
    attempt = inspect_run(directory)["steps"]["cases/case1"]["attempt"]
    reconcile(directory, apply=True, fail_attempt=attempt)
    before = inspect_run(directory)
    (site / "history").write_text(candidate(token, "91_0") + candidate(token, "91_1"))
    with pytest.raises(ValueError):
        reconcile(directory, adopt_batch=token, job_id="91", apply=True)
    assert inspect_run(directory) == before
