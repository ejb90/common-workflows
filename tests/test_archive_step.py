"""Explicit archive steps participate in ordinary workflow scheduling."""

import json
import shlex
import sys

import pytest

import common_workflows as cw
from common_workflows import batch, models

PRODUCER = "study/solve"
SAVE = "study/after/save"


def solve():
    return cw.Task(
        name="solve",
        commands=["echo 42 > answer", "mkdir frames", "echo frame > frames/one"],
        outputs=[cw.Output(path="answer"), cw.Output(path="frames", kind="directory")],
    )


def workflow(destination, *, profile_options=None, **options):
    save = cw.Task(
        name="save",
        archive_from=PRODUCER,
        archive=cw.Archive(name="backup", destination=destination, **(profile_options or {})),
        **options,
    )
    sibling = cw.Task(name="analyse", commands=["cat ../../solve/answer > report"])
    return cw.Workflow(
        name="study",
        tasks=[solve(), cw.Workflow(name="after", mode="parallel", tasks=[save, sibling])],
    )


@pytest.mark.parametrize("filtered", [False, True])
def test_archive_step_runs_with_next_sibling(backend, monkeypatch, filtered):
    monkeypatch.setenv("CW_ARCHIVE_PYTHON", sys.executable)
    destination = backend.root / "backup"
    options = (
        {"scheduler": cw.SlurmScheduler(partition="archive")} if backend.name == "simulated" else {}
    )
    if filtered:
        options["profile_options"] = {"include": ["**/one"], "exclude": ["*.out"]}
    run = backend.submit(workflow(destination, **options), jobs=2)
    if backend.name == "simulated":
        pending = cw.inspect_run(run.directory)["steps"]
        assert pending[PRODUCER]["state"] == "submitted"
        assert not destination.exists()
        backend._simulate(pending)
        cw.reconcile(run.directory, apply=True)
        pending = cw.inspect_run(run.directory)["steps"]
        sibling = pending["study/after/analyse"]
        assert pending[SAVE]["state"] == sibling["state"] == "submitted"
        save_job = pending[SAVE]["job_id"]
        assert save_job != sibling["job_id"]
        args = (backend.root / f"{save_job}.args").read_text()
        assert "--partition=archive" in args.splitlines()
        assert not destination.exists()
    rows = backend.settle(run.directory)
    path = destination / run.id / PRODUCER / rows[PRODUCER]["attempt"] / "backup"
    manifest = json.loads((path / "manifest.json").read_text())
    assert manifest["address"] == PRODUCER
    assert manifest["attempt"] == rows[PRODUCER]["attempt"]
    assert manifest["run_id"] == run.id
    if filtered:
        assert set(manifest["outputs"]) == {"frames/one"}
        assert not (path / "files/answer").exists()
    else:
        assert manifest["outputs"] == json.loads(rows[PRODUCER]["outputs"])
        assert (path / "files/answer").read_text() == "42\n"
    assert (path / "files/frames/one").read_text() == "frame\n"
    assert (backend.work() / "study/after/analyse/report").read_text() == "42\n"
    steps = {step.address: step for step in cw.diagnose(run.directory).steps}
    assert steps[SAVE].archives == {"backup": str(path)}
    assert steps[PRODUCER].archives == {}


@pytest.mark.parametrize(
    ("source", "mode", "reverse", "selected", "message"),
    [
        ("study/missing", "serial", False, None, "unknown producer"),
        (PRODUCER, "serial", True, None, "not guaranteed to finish first"),
        (PRODUCER, "parallel", False, None, "not guaranteed to finish first"),
        (PRODUCER, "serial", False, ["missing"], "declared outputs"),
    ],
)
def test_archive_step_validates_dependency(tmp_path, source, mode, reverse, selected, message):
    save = cw.Task(
        name="save",
        archive_from=source,
        archive=cw.Archive(name="backup", destination=tmp_path / "backup", outputs=selected),
    )
    tasks = [save, solve()] if reverse else [solve(), save]
    with pytest.raises(ValueError, match=message):
        models.resolve(cw.Workflow(name="study", mode=mode, tasks=tasks))


def test_archive_step_yaml(tmp_path):
    destination = tmp_path / "backup"
    spec = tmp_path / "archive.yaml"
    spec.write_text(f"""
archives:
  backup:
    destination: "{destination}"
    include: ["**/answer"]
    exclude: ["*.out"]
workflow:
  name: study
  tasks:
    - name: solve
      commands: ["echo 42 > answer", "mkdir frames", "echo frame > frames/one"]
      outputs: [{{path: answer}}, {{path: frames, kind: directory}}]
    - name: save
      archive_from: study/solve
      archive: backup
""")
    loaded, _ = cw.load_spec(spec)
    profile = cw.Archive(
        name="backup", destination=destination, include=["**/answer"], exclude=["*.out"]
    )
    assert loaded == cw.Workflow(
        name="study",
        tasks=[solve(), cw.Task(name="save", archive_from=PRODUCER, archive=profile)],
    )
    run = cw.conduct(loaded, directory=tmp_path / "run")
    assert run.status == "succeeded"
    (answer,) = destination.rglob("answer")
    assert answer.read_text() == "42\n"
    assert not list(destination.rglob("frames"))


def test_archive_step_source_corruption_and_retry(backend, monkeypatch):
    if backend.name == "slurm":
        pytest.skip("Uses an injected payload with a controller-local path")
    monkeypatch.setenv("CW_ARCHIVE_PYTHON", sys.executable)
    destination = backend.root / "backup"
    marker = shlex.quote(str(backend.root / "injected"))
    payload = batch.payload

    def inject(db, task):
        script = payload(db, task)
        if not task.archive_from:
            return script
        answer = shlex.quote(str(backend.work() / "study/solve/answer"))
        prefix = (
            f"if [[ -e {marker} ]]; then\n"
            f"    echo 42 > {answer}\n"
            "else\n"
            f"    touch {marker}\n"
            f"    echo changed > {answer}\n"
            "fi\n"
        )
        return "#!/usr/bin/env bash\n" + prefix + script

    monkeypatch.setattr(batch, "payload", inject)
    retry = cw.Retry(max_attempts=2, on=cw.RetryOn(exit_codes=[1]))
    run = backend.submit(workflow(destination, retry=retry), jobs=2)
    rows = backend.settle(run.directory)
    assert len(cw.attempts(run.directory, SAVE)) == 2
    assert len(cw.attempts(run.directory, PRODUCER)) == 1
    archive = destination / run.id / PRODUCER / rows[PRODUCER]["attempt"] / "backup"
    assert (archive / "files/answer").read_text() == "42\n"
    assert list(destination.rglob("manifest.json")) == [archive / "manifest.json"]


def test_archive_step_rebases_suite_producer(tmp_path):
    model = tmp_path / "models" / "first"
    model.mkdir(parents=True)
    (model / "model.yaml").write_text("name: first\n")
    destination = tmp_path / "backup"
    suite = cw.Suite(name="suite", workflow=workflow(destination), directories=[model.parent])
    steps = models.resolve(suite)
    assert steps["suite/first/after/save"].archive_from == "suite/first/solve"


def test_archive_step_rebases_grid_producer(tmp_path):
    grid = cw.ParameterSpace(
        name="grid",
        template=workflow(tmp_path / "backup"),
        axes={"size": cw.Parametrisation(values=[1, 2])},
    )
    grid.build()
    steps = models.resolve(grid)
    for case in ("case-1", "case-2"):
        address = f"grid/{case}"
        assert steps[f"{address}/after/save"].archive_from == f"{address}/solve"
