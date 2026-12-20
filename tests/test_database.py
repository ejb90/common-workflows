"""Run-directory lookup and storage configuration across process boundaries."""

import json
from pathlib import Path

import pytest
from click.testing import CliRunner

import common_workflows as cw
from common_workflows.cli import main
from common_workflows.store import Store


def workflow(**options):
    return cw.Workflow(
        name="study",
        tasks=[cw.Task(name=name, commands=["true"]) for name in ("first", "last")],
        **options,
    )


def test_external_database_resume_and_fork(tmp_path):
    db = cw.Database(path=tmp_path / "local files" / "study.sqlite")
    spec = workflow(database=db)
    directory = tmp_path / "run"
    run = cw.conduct(spec, directory=directory, stop_after="study/first")
    assert run.status == "paused"
    assert db.path.is_file() and not (directory / "run.sqlite").exists()
    assert Store(directory).workflow.database == db
    cw.diagnose(directory)
    assert cw.resume(directory).status == "succeeded"
    prior = cw.inspect_run(directory)
    with pytest.raises(ValueError, match="outside the prior"):
        cw.conduct(
            spec,
            directory=tmp_path / "fork",
            prior=directory,
            start_at="study/last",
            database=cw.Database(path=directory / "fork.sqlite"),
        )
    assert not (directory / "fork.sqlite").exists()
    fork = cw.conduct(
        spec,
        directory=tmp_path / "fork",
        prior=directory,
        start_at="study/last",
        database=cw.Database(path=tmp_path / "fork.sqlite"),
    )
    assert fork.status == "succeeded"
    assert cw.inspect_run(directory) == prior
    assert Store(fork.directory).database == tmp_path / "fork.sqlite"
    assert spec.database == db
    locator = directory / ".database.json"
    locator.write_text(json.dumps({"path": str(tmp_path / "fork.sqlite"), "id": run.id}))
    with pytest.raises(ValueError, match="different run"):
        cw.inspect_run(directory)
    db.path.rename(tmp_path / "moved")
    locator.write_text(json.dumps({"path": str(db.path), "id": run.id}))
    with pytest.raises(ValueError, match="missing"):
        cw.resume(directory)
    assert not db.path.exists()


def test_named_workflow_database_keeps_relative_work_path(tmp_path):
    source = tmp_path / "base.yaml"
    source.write_text("""workflows:
  database:
    path: workspace
    database: {path: state.sqlite}
    tasks:
      - name: solve
        commands: ['true']
workflow: database
""")
    spec, _ = cw.load_spec(source)
    assert spec.path == Path("workspace")
    assert spec.database.path == tmp_path / "state.sqlite"


def test_layered_database_and_cli_override(tmp_path):
    base = tmp_path / "specs" / "base.yaml"
    base.parent.mkdir()
    base.write_text("""workflow:
  database: {path: state.sqlite}
  tasks:
    - name: solve
      commands: ['true']
""")
    layer = tmp_path / "layer.yaml"
    layer.write_text("workflow: {database: {backend: sqlite}}")
    args = ["conduct", "--spec", str(base), "--spec", str(layer)]
    cli = CliRunner()
    preview = cli.invoke(main, [*args, "--dry-run"])
    assert preview.exit_code == 0, preview.output
    path = base.parent / "state.sqlite"
    assert json.loads(preview.output)["workflow"]["database"]["path"] == str(path)
    assert not path.exists()
    directory = tmp_path / "run"
    override = tmp_path / "override.sqlite"
    result = cli.invoke(main, [*args, "--database", str(override), "--directory", str(directory)])
    assert result.exit_code == 0, result.output
    assert override.is_file() and not path.exists()
    assert Store(directory).workflow.database.path == override
    assert cli.invoke(main, [*args, str(base)]).exit_code == 2


@pytest.mark.parametrize("suffix", ["", "-wal", "-journal", "-shm"])
def test_existing_files_protected(tmp_path, suffix):
    path = tmp_path / "existing"
    existing = tmp_path / ("existing" + suffix)
    existing.write_text("preserve")
    with pytest.raises(FileExistsError):
        cw.conduct(workflow(database=cw.Database(path=path)), directory=tmp_path / "run")
    assert existing.read_text() == "preserve"
    assert not (tmp_path / "run").exists()


def test_root_only_and_legacy_shape(tmp_path):
    spec = workflow()
    assert "database" not in spec.model_dump()
    with pytest.raises(ValueError, match="root workflow"):
        cw.Workflow(name="root", tasks=[workflow(database=cw.Database(path=tmp_path / "db"))])
    with pytest.raises(ValueError):
        cw.Database(backend="postgresql", path="db")
    with pytest.raises(ValueError, match="reserved"):
        cw.conduct(
            spec, directory=tmp_path / "run", database=cw.Database(path=tmp_path / "run/work/db")
        )


def test_simulated_slurm_database(site):
    shared = site / "shared"
    directory = site / "local"
    spec = workflow(scheduler=cw.SlurmScheduler())
    with pytest.raises(ValueError, match="shared Slurm"):
        cw.conduct(
            spec,
            directory=directory,
            shared_directory=shared,
            database=cw.Database(path=shared / "db"),
        )
    db = cw.Database(path=site / "separate" / "slurm.sqlite")
    run = cw.conduct(spec, directory=directory, shared_directory=shared, database=db)
    assert run.status == "running"
    assert db.path.is_file() and Store(directory).shared == shared
    assert cw.inspect_run(directory)["steps"]["study/first"]["job_id"]
    cw.reconcile(directory)
