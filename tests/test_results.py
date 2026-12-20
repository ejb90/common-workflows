"""Durable simulation results, mutable continuations and cross-run provenance."""

import hashlib
import shutil
import subprocess
from pathlib import Path

import pytest

from common_workflows import (
    Input,
    LocalResultStore,
    Output,
    Restart,
    Result,
    SimulationResult,
    SlurmScheduler,
    Task,
    Workflow,
    conduct,
    diagnose,
    inspect_run,
    load_spec,
    reconcile,
    resume,
)

ADDRESS = "study/solve"


def simulation(root, parent=None, source=None, *, followup=False):
    step = Task(
        name="solve",
        inputs=[Input(source=source, destination="in.dat")] if source else [],
        restart=Restart(result=parent) if parent else None,
        commands=[
            "cat in.dat >> restart.dump",
            "echo mutated > in.dat",
            "mkdir -p frames",
            "cat restart.dump >> frames/series",
        ],
        outputs=[Output(path="restart.dump", min_size=1), Output(path="frames", kind="directory")],
        result=Result(
            name="baseline",
            artifacts={"dump": "restart.dump", "vis": "frames"},
            metadata={"solver": "example"},
        ),
    )
    tasks = [step]
    if followup:
        tasks.append(Task(name="post", commands=["true"]))
    return Workflow(name="study", result_store=root, tasks=tasks)


def test_chained_restarts_without_original_runs(backend):
    root = backend.root / "results"
    store = LocalResultStore(root)
    original = backend.root / "input"
    original.write_text("A\n")
    previous = None
    ids = []
    for index, (inputs, series) in enumerate([("A", "A"), ("AA", "AAA"), ("AAB", "AAAAAB")]):
        source = None if index == 1 else original
        run = backend.submit(simulation(root, previous, source), name=f"run{index}")
        if backend.name == "simulated":
            assert run.results == {}
            with pytest.raises((ValueError, OSError)):
                store.get(inspect_run(run.directory)["steps"][ADDRESS]["attempt"])
        rows = backend.settle(run.directory)
        step = diagnose(run.directory).steps[1]
        manifest = store.verify(step.result_id)
        assert isinstance(manifest, SimulationResult)
        assert manifest.version == 1 and manifest.name == "baseline"
        assert manifest.run_id == run.id and manifest.address == ADDRESS
        assert manifest.id == manifest.attempt == rows[ADDRESS]["attempt"]
        assert manifest.parent_id == step.parent_result_id == previous
        assert manifest.metadata == {"solver": "example"}
        assert set(manifest.inputs) == {"in.dat"}
        staged = manifest.inputs["in.dat"]
        assert staged.path == Path("in.dat") and staged.kind == "file"
        assert staged.size_bytes == 2
        assert staged.sha256 == hashlib.sha256((inputs[-1] + "\n").encode()).hexdigest()
        assert manifest.artifacts["vis"].kind == "directory"
        work = backend.work(f"run{index}") / ADDRESS
        assert (work / "in.dat").read_text() == "mutated\n"
        assert (work / "restart.dump").read_text().splitlines() == list(inputs)
        assert (work / "frames/series").read_text().splitlines() == list(series)
        ids.append(manifest.id)
        previous = manifest.id
        shutil.rmtree(run.directory)
        if backend.name == "simulated":
            shutil.rmtree(backend.work(f"run{index}").parent)
        original.write_text("B\n")
    # Appends must only affect private copies, even for a directory artifact.
    assert [store.verify(i).artifacts["dump"].size_bytes for i in ids] == [2, 4, 6]


@pytest.fixture(scope="module")
def baseline(tmp_path_factory):
    directory = tmp_path_factory.mktemp("baseline")
    source = directory / "input"
    source.write_text("A\n")
    root = directory / "results"
    run = conduct(simulation(root, source=source), directory=directory / "run")
    assert run.status == "succeeded"
    return root, run.results[ADDRESS]


@pytest.fixture
def seed(tmp_path, baseline):
    root, result_id = baseline
    return shutil.copytree(root, tmp_path / "results"), result_id


def test_selected_restart_and_yaml(seed, tmp_path):
    root, result_id = seed
    command = "test ! -e frames && test ! -e in.dat && cat restart.dump > next"
    workflow = Workflow(
        name="study",
        result_store=root,
        tasks=[
            Task(
                name="solve",
                commands=[command],
                restart=Restart(result=result_id, include_inputs=False, artifacts=["dump"]),
                outputs=[Output(path="next")],
                result=Result(name="again", include_inputs=False, artifacts={"new": "next"}),
            )
        ],
    )
    yaml = tmp_path / "study.yaml"
    yaml.write_text(f"""
workflow:
  name: study
  result_store: "{root}"
  tasks:
    - name: solve
      commands: ["{command}"]
      restart:
        result: "{result_id}"
        include_inputs: false
        artifacts: [dump]
      outputs: [{{path: next}}]
      result:
        name: again
        include_inputs: false
        artifacts: {{new: next}}
""")
    loaded, _ = load_spec(yaml)
    assert loaded == workflow
    run = conduct(loaded, directory=tmp_path / "run")
    assert run.status == "succeeded"
    manifest = LocalResultStore(root).verify(run.results[ADDRESS])
    assert manifest.inputs == {} and set(manifest.artifacts) == {"new"}
    assert (run.directory / "work" / ADDRESS / "next").read_text() == "A\n"


@pytest.mark.parametrize("damage", ["missing", "changed", "link", "directory", "manifest"])
def test_untrusted_restart_never_launches(seed, tmp_path, damage):
    root, result_id = seed
    obj = root / "objects" / result_id
    dump = obj / "artifacts/restart.dump"
    if damage == "missing":
        dump.unlink()
    elif damage == "changed":
        dump.write_text("Z\n")  # same size
    elif damage == "link":
        dump.rename(tmp_path / "original")
        dump.symlink_to(tmp_path / "original")
    elif damage == "directory":
        (obj / "artifacts/frames/sneaky").symlink_to(dump)
    else:
        path = obj / "manifest.json"
        path.write_text(path.read_text().replace("baseline", "tampered"))
    with pytest.raises((ValueError, OSError)):
        LocalResultStore(root).verify(result_id)
    run = conduct(simulation(root, result_id), directory=tmp_path / "consumer")
    assert run.status == "failed" and not run.results
    row = inspect_run(run.directory)["steps"][ADDRESS]
    assert row["exit_code"] is None and row["detail"]
    diagnostic = diagnose(run.directory).steps[1]
    assert diagnostic.parent_result_id == result_id and diagnostic.result_id is None
    assert diagnostic.reason == "restart_failed"


@pytest.mark.parametrize("command,code", [("exit 7", 7), ("true", 0)])
def test_requires_success_and_verified_outputs(tmp_path, command, code):
    root = tmp_path / "results"
    task = Task(
        name="solve",
        commands=["echo incomplete > dump", command],
        outputs=[Output(path="dump", contains="complete!")],
        result=Result(name="failed", artifacts={"restart": "dump"}),
    )
    run = conduct(
        Workflow(name="study", result_store=root, tasks=[task]), directory=tmp_path / "run"
    )
    assert run.status == "failed" and not run.results
    row = inspect_run(run.directory)["steps"][ADDRESS]
    assert row["exit_code"] == code
    assert diagnose(run.directory).steps[1].result_id is None
    with pytest.raises((ValueError, OSError)):
        LocalResultStore(root).get(row["attempt"])


def test_recovery_after_publication_before_step_commit(seed, tmp_path, monkeypatch):
    root, parent = seed
    directory = tmp_path / "run"
    publish = LocalResultStore.publish

    def crash(*args, **kwargs):
        publish(*args, **kwargs)
        raise RuntimeError("simulated interruption")

    with monkeypatch.context() as patch:
        patch.setattr(LocalResultStore, "publish", crash)
        with pytest.raises(RuntimeError, match="simulated interruption"):
            conduct(simulation(root, parent), directory=directory)
    row = inspect_run(directory)["steps"][ADDRESS]
    assert row["state"] == "checking"
    manifest = LocalResultStore(root).verify(row["attempt"])
    reconcile(directory, apply=True)
    reconcile(directory, apply=True)
    assert inspect_run(directory)["status"] == "succeeded"
    assert diagnose(directory).steps[1].result_id == manifest.id
    assert LocalResultStore(root).verify(manifest.id) == manifest
    assert (directory / "work" / ADDRESS / "restart.dump").read_text() == "A\nA\n"


def test_fork_resume_and_original_evidence(seed, tmp_path):
    root, parent = seed
    workflow = simulation(root, parent, followup=True)
    original = conduct(workflow, directory=tmp_path / "paused", stop_after=ADDRESS)
    assert original.status == "paused"
    before = inspect_run(original.directory)
    fork = conduct(
        workflow, directory=tmp_path / "fork", prior=original.directory, start_at="study/post"
    )
    assert fork.status == "succeeded"
    step = diagnose(fork.directory).steps[1]
    assert step.reused and step.parent_result_id == parent
    assert step.result_id == original.results[ADDRESS] == fork.results[ADDRESS]
    assert (fork.directory / "work" / ADDRESS / "restart.dump").read_text() == "A\nA\n"
    assert inspect_run(original.directory) == before
    assert resume(original.directory).status == "succeeded"


@pytest.mark.parametrize("corrupt", ["parent", "published"])
def test_resume_and_fork_recheck_restart(seed, tmp_path, corrupt):
    root, parent = seed
    workflow = simulation(root, parent, followup=True)
    run = conduct(workflow, directory=tmp_path / "paused", stop_after=ADDRESS)
    before = inspect_run(run.directory)
    result_id = parent if corrupt == "parent" else run.results[ADDRESS]
    (root / "objects" / result_id / "artifacts/restart.dump").write_text("changed")
    with pytest.raises(ValueError):
        resume(run.directory)
    with pytest.raises(ValueError):
        conduct(workflow, directory=tmp_path / "new", prior=run.directory, start_at="study/post")
    assert inspect_run(run.directory) == before


def test_declarations_are_explicit_and_safe(tmp_path):
    with pytest.raises(ValueError):
        Restart(result="../outside")
    with pytest.raises(ValueError):
        Restart(result="a" * 32, artifacts=["dump", "dump"])
    with pytest.raises(ValueError):
        Result(name="unsafe", artifacts={"dump": "../outside"})
    with pytest.raises(ValueError):
        Task(
            name="solve",
            commands=["true"],
            result=Result(name="sample", artifacts={"dump": "undeclared"}),
        )
    with pytest.raises(ValueError, match="result_store"):
        conduct(
            Workflow(
                name="study",
                tasks=[Task(name="solve", commands=["true"], result=Result(name="sample"))],
            ),
            directory=tmp_path / "run",
        )
    assert not (tmp_path / "run").exists()


@pytest.mark.parametrize("destination", ["frames/child", "restart.dump"])
def test_ordinary_input_cannot_overwrite_restart_artifact(seed, tmp_path, destination):
    root, parent = seed
    source = tmp_path / "replacement"
    source.write_text("new")
    task = Task(
        name="solve",
        commands=["touch launched"],
        restart=Restart(result=parent),
        inputs=[Input(source=source, destination=destination)],
    )
    run = conduct(
        Workflow(name="study", result_store=root, tasks=[task]), directory=tmp_path / "new"
    )
    assert run.status == "failed"
    assert not (run.directory / "work" / ADDRESS / "launched").exists()
    LocalResultStore(root).verify(parent)


def test_ordinary_snapshot_shape_and_no_store_requirement(tmp_path):
    workflow = Workflow(name="study", tasks=[Task(name="solve", commands=["true"])])
    fields = workflow.model_dump(mode="json")
    assert "result_store" not in fields
    assert not {"result", "restart"}.intersection(fields["tasks"][0])
    run = conduct(workflow, directory=tmp_path / "run")
    assert run.results == {}
    step = diagnose(run.directory).steps[1]
    assert step.result_id is None and step.parent_result_id is None


def test_result_failure_preserves_successful_exit_and_file_checks(seed, tmp_path, monkeypatch):
    root, result_id = seed

    def fail(*args, **kwargs):
        raise OSError("store unavailable")

    monkeypatch.setattr(LocalResultStore, "publish", fail)
    run = conduct(simulation(root, result_id), directory=tmp_path / "consumer")
    assert run.status == "failed" and not run.results
    step = diagnose(run.directory).steps[1]
    assert step.reason == "publication_failed" and step.exit_code == 0
    assert step.parent_result_id == result_id and step.result_id is None
    assert {item.path: item.mode for item in step.inputs} == {
        "in.dat": "restart_input",
        "restart.dump": "restart_artifact",
        "frames": "restart_artifact",
    }
    assert all(item.status == "passed" and item.sha256 for item in step.inputs + step.outputs)
    LocalResultStore(root).verify(result_id)


def test_result_store_must_survive_original_run(tmp_path):
    directory = tmp_path / "run"
    with pytest.raises(ValueError, match="result_store"):
        conduct(simulation(directory / "archive"), directory=directory)
    assert not directory.exists()


def test_receipt_alone_cannot_publish(site):
    root = site / "results"
    source = site / "input"
    source.write_text("A\n")
    workflow = simulation(root, source=source).model_copy(
        update={"scheduler": SlurmScheduler(wallclock=60)}
    )
    run = conduct(workflow, directory=site / "db", shared_directory=site / "shared")
    subprocess.run(["bash", (site / "91.script").read_text()], check=True, timeout=10)
    reconcile(run.directory, apply=True)
    step = diagnose(run.directory).steps[1]
    assert step.result_id is None
    with pytest.raises((ValueError, OSError)):
        LocalResultStore(root).get(step.attempt_id)
    (site / "history").write_text("91|FAILED\n")
    reconcile(run.directory, apply=True)
    step = diagnose(run.directory).steps[1]
    assert step.state == "failed" and step.result_id is None
    with pytest.raises((ValueError, OSError)):
        LocalResultStore(root).get(step.attempt_id)
