"""Contracts for offline diagnosis, including pre-diagnostics run stores."""

import json
from pathlib import Path

import pytest
from alembic import command
from alembic.config import Config
from click.testing import CliRunner
from sqlalchemy import create_engine

import common_workflows as cw
from common_workflows import accounting, slurm, store
from common_workflows.cli import main


def pipeline():
    return cw.Workflow(
        name="study",
        tasks=[
            cw.Task(
                name="prepare",
                commands=["echo X > grid"],
                outputs=[cw.Output(path="grid", min_size=10)],
            ),
            cw.Task(name="solve", commands=["true"]),
        ],
    )


@pytest.fixture(params=["local_1", "slurm_2"])
def legacy(request, tmp_path):
    """Build a paused database at the actual historical migration head."""
    wf = cw.Workflow(name="study", tasks=[cw.Task(name="solve", commands=["true"])])
    data = store.snapshot(wf, {}, cw.resolve(wf))
    db = create_engine(f"sqlite:///{tmp_path}/run.sqlite")
    (tmp_path / "work/study").mkdir(parents=True)
    with db.begin() as c:
        cfg = Config()
        cfg.set_main_option("script_location", str(Path(store.__file__).parent / "migrations"))
        cfg.attributes["connection"] = c
        command.upgrade(cfg, request.param)
        c.exec_driver_sql(
            "INSERT INTO run(id,status,snapshot,digest) VALUES('old','paused',?,?)",
            (data, store.digest(data)),
        )
        c.exec_driver_sql(
            "INSERT INTO steps(address,ordinal,id,attempt,state,inputs) VALUES ('study',0,'a','b','active','{}'),('study/solve',1,'c','d','waiting',NULL)"
        )
    db.dispose()
    return tmp_path


def test_legacy_read_resume_reconcile(legacy):
    report = cw.inspect_run(legacy)
    assert "iterations" not in report
    assert json.loads(CliRunner().invoke(main, ["viz", str(legacy), "--json"]).stdout) == report
    assert cw.diagnose(legacy).status == "paused"
    assert cw.resume(legacy).status == "succeeded"
    assert cw.reconcile(legacy, apply=True) == []
    assert cw.diagnose(legacy).status == "succeeded"


def test_failure_export_and_cli(tmp_path):
    directory = tmp_path / "private root"
    wf = pipeline()
    wf.tasks[0].commands.insert(0, "echo SECRET_PAYLOAD")
    cw.conduct(wf, directory=directory)
    before = cw.inspect_run(directory)
    report = cw.diagnose(directory)
    parent, failed, skipped = report.steps
    assert parent.caused_by == [failed.address] and parent.policy["required"] == 2
    assert failed.reason == "output_too_small" and failed.exit_code == 0
    assert failed.outputs[0].size_bytes == 2 and failed.outputs[0].minimum_bytes == 10
    assert failed.outputs[0].status == "failed"
    assert "verification" in failed.durations_seconds
    assert skipped.caused_by == [failed.address] and skipped.reason == "parent_stop_policy"
    assert "stdout" not in skipped.paths
    assert report.path(failed.paths["stdout"]).read_text() == "SECRET_PAYLOAD\n"
    assert "SECRET_PAYLOAD" not in report.model_dump_json()
    assert str(directory) not in report.model_dump_json()
    runner = CliRunner()
    result = runner.invoke(main, ["diagnose", str(directory), "--step", "study/prepare"])
    assert result.exit_code == 0, result.output
    assert "output too small" in result.output and "Bash exit 0" in result.output
    assert str(report.path(failed.paths["stderr"])) in result.output
    exported = runner.invoke(
        main, ["diagnose", str(directory), "--attempt", failed.attempt_id, "--export"]
    )
    assert exported.exit_code == 0, exported.output
    folder = Path(exported.stdout.strip())
    data = cw.DiagnosticReport.model_validate_json((folder / "report.json").read_text())
    assert len(data.steps) == 1 and data.steps[0].reason == failed.reason
    assert (
        json.loads((folder / "schema.json").read_text()) == cw.DiagnosticReport.model_json_schema()
    )
    assert [
        json.loads(line) for line in (folder / "events.jsonl").read_text().splitlines()
    ] == data.model_dump()["events"]
    assert all(p.stat().st_mode & 0o077 == 0 for p in folder.iterdir())
    assert cw.inspect_run(directory) == before
    with pytest.raises(ValueError, match="mismatched"):
        cw.diagnose(directory, step=parent.address, attempt=failed.attempt_id)


def test_export_error_preserves_run(tmp_path, monkeypatch):
    directory = tmp_path / "run"
    cw.conduct(pipeline(), directory=directory)
    before = cw.inspect_run(directory)

    def broken(*args):
        raise OSError("disk full")

    monkeypatch.setattr("os.rename", broken)
    with pytest.raises(OSError, match="disk full"):
        cw.export_diagnostics(directory)
    assert not list((directory / "diagnostics").iterdir())
    assert cw.inspect_run(directory) == before


def test_verbose_is_scoped_to_stderr(tmp_path):
    spec = tmp_path / "w.yaml"
    spec.write_text(
        'workflow: {name: w, tasks: [{name: t, commands: ["echo PRIVATE > data"], outputs: [{path: data}]}]}'
    )
    runner = CliRunner()
    directory = tmp_path / "run"
    debug = runner.invoke(main, ["-v", "conduct", "-v", str(spec), "--directory", str(directory)])
    assert debug.exit_code == 0, debug.output
    assert "INFO" in debug.stderr and "DEBUG" in debug.stderr and "Verify w/t" in debug.stderr
    assert "PRIVATE" not in debug.output
    for mode in ("--events", "--json"):
        result = runner.invoke(main, ["diagnose", "-vv", str(directory), mode])
        assert result.exit_code == 0 and "DEBUG" in result.stderr
        if mode == "--json":
            assert json.loads(result.stdout)["status"] == "succeeded"
        else:
            assert [json.loads(line)["seq"] for line in result.stdout.splitlines()] == list(
                range(1, len(cw.inspect_run(directory)["events"]) + 1)
            )
    assert not runner.invoke(main, ["viz", str(directory), "--json"]).stderr


def submit(site):
    workflow = cw.Workflow(
        name="study",
        mode="parallel",
        scheduler=cw.SlurmScheduler(wallclock=61),
        tasks=[cw.Task(name=key, commands=["true"]) for key in ("a", "b")],
    )
    return cw.conduct(
        workflow, directory=site / "local", shared_directory=site / "shared"
    ).directory


def test_wait_reasons_and_observation_coalescing(site, monkeypatch):
    directory = submit(site)
    (site / "queue").write_text("91_0|PENDING|JobArrayTaskLimit|\n91_1|RUNNING|None|node1\n")
    prior = cw.inspect_run(directory)
    assert "JobArrayTaskLimit" in cw.reconcile(directory)[0]
    assert cw.inspect_run(directory) == prior
    cw.reconcile(directory, apply=True)
    report = cw.diagnose(directory)
    step = report.steps[1]
    assert step.reason == "pending_allocation"
    assert step.requested_wallclock_seconds == 61 and step.request["wallclock"] == 120
    assert step.observations["scheduler"]["reason"] == "JobArrayTaskLimit"
    cw.reconcile(directory, apply=True)
    assert cw.diagnose(directory).through_event == report.through_event
    (site / "queue").write_text("")
    (site / "history").write_text("91_0|COMPLETED\n")
    cw.reconcile(directory, apply=True)
    assert cw.diagnose(directory).steps[1].reason == "receipt_missing"
    assert cw.diagnose(directory).steps[2].reason == "awaiting_accounting"
    receipt = site / "shared/attempts" / step.attempt_id / "exit"
    receipt.write_text("invalid")
    cw.reconcile(directory, apply=True)
    assert cw.diagnose(directory).steps[1].reason == "receipt_malformed"
    monkeypatch.setattr(
        slurm, "_run", lambda *args: pytest.fail("offline inspection queried Slurm")
    )
    assert cw.diagnose(directory).status == "running"


def test_selected_slurm_refresh_is_diagnostic_only(site, monkeypatch):
    directory = submit(site)
    before = cw.inspect_run(directory)["steps"]
    token = before["study/a"]["batch_token"]

    def sample(command, *args):
        if command == "sacct":
            values = {
                "JobID": "91_0",
                "JobIDRaw": "92",
                "JobName": token,
                "Cluster": "test",
                "State": "FAILED",
                "ExitCode": "7:0",
                "DerivedExitCode": "0:0",
                "ElapsedRaw": "4",
                "TotalCPU": "00:00.002",
                "Submit": "2026-12-16T12:00:00",
                "Start": "2026-12-16T12:00:03",
            }

            def line(v):
                return "|".join(v.get(k, "") for k in accounting.FIELDS.split(","))

            return "\n".join(
                [
                    line(values),
                    line({**values, "JobID": "91_0.batch", "JobIDRaw": "92.batch"}),
                    line({**values, "JobID": "91_1"}),
                ]
            )
        if command == "scontrol":
            return json.dumps(
                {
                    "jobs": [
                        {"job_id": 91, "array_job_id": 91, "array_task_id": 1, "name": token},
                        {
                            "job_id": 92,
                            "cluster": "test",
                            "array_job_id": 91,
                            "array_task_id": 0,
                            "name": token,
                            "command": "SECRET",
                        },
                    ]
                }
            )
        assert command == "sstat" and "--jobs=92" in args
        return "92.batch|00:00.001|10K\n93.batch|00:00.001|20K"

    monkeypatch.setattr(slurm, "_run", sample)
    result = cw.diagnose(directory, step="study/a", refresh=True)
    assert "SECRET" not in result.model_dump_json()
    obs = result.steps[0].observations
    item = obs["sacct"]["allocation"]
    assert item["exit"] == {"status": 7, "signal": 0} and item["derived_exit"]["status"] == 0
    assert item["queue_seconds"] == 3 and item["max_rss"] is None
    assert len(obs["sacct"]["steps"]) == 1
    assert obs["scontrol"]["raw_id"] == "92" and len(obs["sstat"]["steps"]) == 1
    assert cw.inspect_run(directory)["steps"] == before
    assert cw.diagnose(directory).steps[2].observations == {}
    token = "incorrect"
    assert (
        cw.diagnose(directory, refresh=True).steps[1].observations["sacct"]["availability"]
        == "identity_conflict"
    )

    def down(*args):
        raise slurm.SchedulerError("permission denied")

    monkeypatch.setattr(slurm, "_run", down)
    result = cw.diagnose(directory, refresh=True)
    assert result.steps[1].observations["sacct"]["availability"] == "permission_denied"
    assert result.steps[1].observations["sacct"]["last_success"]
    assert cw.inspect_run(directory)["steps"] == before


def test_diagnostic_request_preserves_array_grouping():
    requested = cw.SlurmScheduler(wallclock=61)
    effective = cw.SlurmScheduler(wallclock=120)
    assert requested.requested_seconds == 61
    assert requested == effective
    assert hash(requested) == hash(effective)


def test_legacy_clients_and_step_identity(site, monkeypatch):
    directory = submit(site)
    token = cw.inspect_run(directory)["steps"]["study/a"]["batch_token"]

    def old_client(command, *args):
        if command == "sacct":
            if args[-1] != "--format=" + accounting.BASE:
                raise slurm.SchedulerError("Invalid field requested")
            return "\n".join(
                [
                    f"91_0|92|{token}|test|RUNNING|0:0|0",
                    "91_0.0|92.0|worker|test|COMPLETED|0:0|0",
                    "91_0.batch|92.1|batch|test|FAILED|1:0|0",
                    "91_0.extern|92.extern|extern|other|FAILED|1:0|0",
                ]
            )
        if command == "scontrol":
            if "--json" in args:
                raise slurm.SchedulerError("unrecognized option")
            return f"JobId=92 ArrayJobId=91 ArrayTaskId=0 JobName={token} NodeList=node"
        assert command == "sstat"
        return "92.batch|213503982334-14:25:51|"

    monkeypatch.setattr(slurm, "_run", old_client)
    obs = cw.diagnose(directory, step="study/a", refresh=True).steps[0].observations
    assert obs["sacct"]["coverage"] == "basic"
    assert obs["sacct"]["allocation"]["elapsed_seconds"] == 0
    assert [s["raw_id"] for s in obs["sacct"]["steps"]] == ["92.0"]
    assert obs["scontrol"]["format"] == "text"
    assert obs["sstat"]["steps"][0]["average_cpu"] is None
