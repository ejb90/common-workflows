"""Standalone creation preserves the producing run and its saved evidence."""

import json
import shutil

import pytest
from click.testing import CliRunner

import common_workflows as cw
from common_workflows import archiving
from common_workflows.cli import main


@pytest.fixture
def produced(tmp_path):
    run = cw.conduct(
        cw.Workflow(
            name="study",
            tasks=[
                cw.Task(
                    name="solve",
                    commands=["echo 42 > answer", "mkdir frames", "echo frame > frames/one"],
                    outputs=[cw.Output(path="answer"), cw.Output(path="frames", kind="directory")],
                )
            ],
        ),
        directory=tmp_path / "producer",
    )
    assert run.status == "succeeded"
    return run


def invoke(*args):
    result = CliRunner().invoke(main, list(map(str, args)))
    assert result.exit_code == 0, (result.output, result.exception)
    return result.output


def snapshot(run):
    return {
        p.relative_to(run.directory): (p.read_bytes(), p.stat().st_mtime_ns)
        for p in run.directory.rglob("*")
        if p.is_file()
    }


@pytest.mark.parametrize("compression", [None, "gzip"])
def test_archive_inspection_without_source(produced, tmp_path, compression):
    saved = cw.inspect_run(produced.directory)["steps"]["study/solve"]
    path = archiving.publish(
        cw.Archive(name="backup", destination=tmp_path / "archives", compression=compression),
        produced.directory / "work/study/solve",
        json.loads(saved["outputs"]),
        run_id=produced.id,
        address="study/solve",
        attempt=saved["attempt"],
    )
    shutil.rmtree(produced.directory)
    report = archiving.inspect_archive(path)
    assert report["run_id"] == produced.id
    assert report["address"] == "study/solve"
    assert report["outputs"] == json.loads(saved["outputs"])
    if compression is None:
        (path / "files/answer").write_text("broken")
    else:
        path.write_bytes(b"not a gzip archive")
    with pytest.raises((ValueError, OSError)):
        archiving.inspect_archive(path)


def test_create_preview_and_publish_leave_source_unchanged(produced, tmp_path):
    before = snapshot(produced)
    destination = tmp_path / "archives"
    args = [
        "archive",
        "create",
        produced.directory,
        "--step",
        "study/solve",
        "--destination",
        destination,
    ]
    preview = json.loads(invoke(*args, "--dry-run"))
    assert "answer" in json.dumps(preview)
    assert not destination.exists()
    assert snapshot(produced) == before
    invoke(*args)
    paths = list(destination.rglob("manifest.json"))
    assert len(paths) == 1
    assert (paths[0].parent / "files/answer").read_text() == "42\n"
    assert snapshot(produced) == before


def test_input_toml_and_cli_override(produced, tmp_path):
    config = tmp_path / "archive.toml"
    config.write_text(f'''[archive]
step = "study/solve"
destination = "{tmp_path / "configured"}"
name = "configured"
compression = "gzip"
''')
    selected = tmp_path / "chosen"
    invoke(
        "archive",
        "create",
        produced.directory,
        "--config",
        config,
        "--destination",
        selected,
        "--name",
        "cli",
    )
    assert not (tmp_path / "configured").exists()
    archives = list(selected.rglob("cli.tar.gz"))
    assert len(archives) == 1
    assert archiving.inspect_archive(archives[0])["name"] == "cli"


def test_changed_source_is_refused(produced, tmp_path):
    (produced.directory / "work/study/solve/answer").write_text("changed")
    destination = tmp_path / "archives"
    result = CliRunner().invoke(
        main,
        [
            "archive",
            "create",
            str(produced.directory),
            "--step",
            "study/solve",
            "--destination",
            str(destination),
        ],
    )
    assert result.exit_code != 0
    assert not list(destination.rglob("manifest.json"))


def test_slurm_default_profile_preview_and_execution(site, produced, monkeypatch):
    import subprocess
    import sys

    monkeypatch.setenv("CW_ARCHIVE_PYTHON", sys.executable)
    config = site / "archive.toml"
    destination = site / "archives"
    job = site / "archive-job"
    shared = site / "archive-shared"
    config.write_text(f'''[archive]
step = "study/solve"
destination = "{destination}"
slurm = true
job_directory = "{job}"
shared_directory = "{shared}"
[slurm.default]
partition = "transfer"
account = "physics"
wallclock = 120
''')
    args = ["archive", "create", produced.directory, "--config", config]
    preview = json.loads(invoke(*args, "--dry-run"))
    assert "transfer" in json.dumps(preview)
    assert "physics" in json.dumps(preview)
    assert not destination.exists() and not job.exists() and not shared.exists()
    assert not (site / "91.args").exists()
    invoke(*args)
    arguments = (site / "91.args").read_text()
    assert "--partition=transfer" in arguments
    assert "--account=physics" in arguments
    assert not destination.exists()
    assert json.loads(invoke("archive", "status", job))["publication"] == "unconfirmed"
    script = (site / "91.script").read_text()
    result = subprocess.run(["bash", script], check=False, timeout=20)
    assert result.returncode == 0
    (site / "history").write_text("91|COMPLETED\n")
    cw.reconcile(job, apply=True)
    assert cw.inspect_run(job)["status"] == "succeeded"
    paths = list(destination.rglob("manifest.json"))
    assert len(paths) == 1
    assert archiving.inspect_archive(paths[0].parent)["run_id"] == produced.id
    assert json.loads(invoke("archive", "status", job))["publication"] == "verified"
    assert json.loads(invoke("archive", "verify", paths[0].parent))["run_id"] == produced.id
    (paths[0].parent / "files/answer").write_text("corrupt")
    result = CliRunner().invoke(main, ["archive", "status", str(job)])
    assert result.exit_code != 0


def test_main_toml_default_profile_and_input_override(site, produced, monkeypatch):
    config_root = site / "config"
    common = config_root / "common-workflows"
    common.mkdir(parents=True)
    (common / "config.toml").write_text(f'''[archive]
step = "study/solve"
destination = "{site / "global-archive"}"
slurm = true
job_directory = "{site / "job"}"
shared_directory = "{site / "shared"}"
[slurm.default]
partition = "global-transfer"
account = "global-account"
wallclock = 120
''')
    monkeypatch.setenv("XDG_CONFIG_HOME", str(config_root))
    config = site / "override.toml"
    config.write_text('[slurm.default]\npartition = "input-transfer"\n')
    preview = json.loads(
        invoke("archive", "create", produced.directory, "--config", config, "--dry-run")
    )
    data = json.dumps(preview)
    assert "input-transfer" in data and "global-account" in data
    assert "global-transfer" not in data
    assert not (site / "job").exists() and not (site / "91.args").exists()


def test_slurm_unknown_submission_has_no_verified_publication(site, produced, monkeypatch):
    job = site / "job"
    destination = site / "archives"
    monkeypatch.setenv("FAULT", "lost")
    result = CliRunner().invoke(
        main,
        [
            "archive",
            "create",
            str(produced.directory),
            "--step",
            "study/solve",
            "--destination",
            str(destination),
            "--slurm",
            "--job-directory",
            str(job),
            "--shared-directory",
            str(site / "shared"),
        ],
    )
    assert result.exit_code != 0
    rows = cw.inspect_run(job)["steps"]
    claim = rows["archive/publish"]
    assert claim["state"] == "submitting" and claim["job_id"] is None
    assert not destination.exists()
    assert json.loads(invoke("archive", "status", job))["publication"] == "unconfirmed"
    assert not (site / "92.args").exists()


@pytest.mark.parametrize("terminal", ["CANCELLED", "FAILED"])
def test_slurm_terminal_failure_never_claims_publication(site, produced, terminal):
    job = site / "job"
    destination = site / "archives"
    invoke(
        "archive",
        "create",
        produced.directory,
        "--step",
        "study/solve",
        "--destination",
        destination,
        "--slurm",
        "--job-directory",
        job,
        "--shared-directory",
        site / "shared",
    )
    if terminal == "CANCELLED":
        cw.cancel(job)
    (site / "history").write_text(f"91|{terminal}\n")
    cw.reconcile(job, apply=True)
    state = json.loads(invoke("archive", "status", job))
    assert state["status"] in {"cancelled", "failed"}
    assert state["publication"] == "unconfirmed"
    assert not destination.exists()


def test_filtered_archive_status_survives_source_removal(site, produced, monkeypatch):
    import subprocess
    import sys

    monkeypatch.setenv("CW_ARCHIVE_PYTHON", sys.executable)
    job = site / "job"
    destination = site / "archives"
    invoke(
        "archive",
        "create",
        produced.directory,
        "--step",
        "study/solve",
        "--destination",
        destination,
        "--include",
        "frames/one",
        "--slurm",
        "--job-directory",
        job,
        "--shared-directory",
        site / "shared",
    )
    result = subprocess.run(["bash", (site / "91.script").read_text()], check=False, timeout=20)
    assert result.returncode == 0
    (site / "history").write_text("91|COMPLETED\n")
    cw.reconcile(job, apply=True)
    shutil.rmtree(produced.directory)
    report = json.loads(invoke("archive", "status", job))
    assert report["publication"] == "verified"
    path = next(destination.rglob("manifest.json")).parent
    assert archiving.inspect_archive(path)["outputs"].keys() == {"frames/one"}
    assert not (path / "files/answer").exists()
