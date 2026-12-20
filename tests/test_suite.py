"""Discovery, expansion and execution of static model suites."""

import hashlib
import json
from pathlib import Path

import pytest

import common_workflows as cw
from common_workflows import store


def model(directory, name, extra=""):
    directory.mkdir(parents=True)
    (directory / "model.yaml").write_text(f"name: {name}\n{extra}")
    (directory / "value").write_text(name)
    return directory


def template():
    return cw.Workflow(
        name="simulation",
        tasks=[
            cw.Task(
                name="prepare",
                commands=["cat ../inputs/value > answer"],
                outputs=[cw.Output(path="answer", min_size=1)],
            ),
            cw.Task(
                name="check",
                inputs=[cw.Input(producer="simulation/prepare", source="answer")],
                commands=["cmp answer ../inputs/value"],
            ),
        ],
    )


def suite(root, **options):
    return cw.Suite(name="suite", workflow=template(), directories=[root], **options)


def names(models):
    return [item.name for item in models]


def test_discovery_prunes_models_exclusions_and_depth(tmp_path):
    root = tmp_path / "catalogue"
    first = model(root / "a", "first")
    model(first / "nested", "nested")
    model(root / "b/sub", "second")
    model(root / ".venv", "ignore")
    model(root / ".git", "hidden")
    model(root / "old-1", "archive")
    assert names(suite(root, max_depth=1).discover()) == ["first", "archive"]
    assert names(suite(first, max_depth=0).discover()) == ["first"]
    assert suite(root, max_depth=0).discover() == []
    filtered = suite(root, exclude=["old-*", ".venv", ".git"])
    assert names(filtered.discover()) == ["first", "second"]
    with pytest.raises(ValueError):
        suite(root, max_depth=-1)


def test_discovery_links_cycles_and_overlapping_roots(tmp_path):
    root = tmp_path / "root"
    first = model(root / "local", "local")
    outside = model(tmp_path / "external", "linked")
    (root / "remote").symlink_to(outside, target_is_directory=True)
    (root / "loop").symlink_to(root, target_is_directory=True)
    assert names(suite(root).discover()) == ["local"]
    spec = cw.Suite(
        name="study", workflow=template(), directories=[root, first], follow_symlinks=True
    )
    found = spec.discover()
    assert names(found) == ["local", "linked"]
    assert found == spec.discover()
    assert all(isinstance(item, cw.Model) for item in found)
    assert {item.directory.resolve() for item in found} == {first, outside}


def test_selection_searches_nested_metadata_and_combines_groups(tmp_path):
    model(tmp_path / "a", "Alpha", "settings: {Physics: [FINE, 42]}\n")
    model(tmp_path / "b", "Beta", "tags: [fine]\n")
    model(tmp_path / "c", "Fine", "# fine\n")
    selected = suite(tmp_path, keywords=["phys", "fine", "42"]).select()
    assert names(selected) == ["Alpha"]
    assert selected[0].metadata["settings"]["Physics"] == ["FINE", 42]
    assert selected[0].digest and selected[0].key == "Alpha"
    assert names(suite(tmp_path, names=["Beta", "Fine"], keywords=["FINE"]).select()) == ["Beta"]
    assert names(suite(tmp_path, names=["alpha", "Beta"]).select()) == ["Beta"]
    spec = suite(
        tmp_path, names=["Fine"], keywords=["fine", "absent"], keyword_logic="or", filter_logic="or"
    )
    assert names(spec.select()) == ["Alpha", "Beta", "Fine"]


@pytest.mark.parametrize("data", ["name: ' '", "tags: [example]", "name: x\nname: y", "name: ["])
def test_invalid_definition_identifies_file(tmp_path, data):
    path = tmp_path / "model.yaml"
    path.write_text(data)
    with pytest.raises(ValueError) as failure:
        suite(tmp_path).discover()
    assert str(path) in str(failure.value)


def test_failed_build_never_publishes_partial_children(tmp_path):
    root = tmp_path / "models"
    model(root / "a", "same")
    model(root / "b", "same")
    model(root / "c", "other")
    assert names(suite(root, names=["other"]).select()) == ["other"]
    for spec in (suite(root), suite(root, names=["missing"])):
        with pytest.raises(ValueError):
            cw.conduct(spec, directory=tmp_path / "run")
        assert not spec.tasks and not (tmp_path / "run").exists()


def test_explicit_build_is_idempotent_and_isolated(tmp_path):
    model(tmp_path / "a", "a")
    model(tmp_path / "b", "b")
    original = template()
    spec = cw.Suite(name="suite", workflow=original, directories=[tmp_path], max_parallel=1)
    assert isinstance(spec, cw.Workflow)
    assert spec.build() is None
    model(tmp_path / "c", "c")
    spec.build()
    assert (spec.mode, spec.success, spec.failure) == ("parallel", "all", "continue")
    assert names(spec.tasks) == ["a", "b"]
    assert original == template()
    steps = cw.resolve(spec)
    for key in ("a", "b"):
        assert steps[f"suite/{key}/check"].inputs[0].producer == f"suite/{key}/prepare"
    assert steps["suite/a/prepare"] is not steps["suite/b/prepare"]


def test_suite_executes_isolated_models(backend, tmp_path):
    root = tmp_path / "models"
    for key in ("a", "b"):
        model(root / key, key)
    spec = suite(root, path=Path("cases"))
    spec.build()
    steps = backend.run(spec)
    for key in ("a", "b"):
        assert steps[f"suite/{key}/check"]["state"] == "succeeded"
        assert (backend.work() / "cases" / key / "check/answer").read_text() == key


def test_nested_auto_build_resume_uses_saved_selection(tmp_path):
    root = tmp_path / "models"
    model(root / "a", "alpha")
    study = cw.Workflow(name="study", tasks=[cw.Task(name="setup", commands=["true"]), suite(root)])
    run = cw.conduct(study, directory=tmp_path / "run", stop_after="study/setup")
    assert run.status == "paused"
    model(root / "b", "alpha")  # Duplicate would fail a fresh discovery.
    assert cw.resume(run.directory).status == "succeeded"
    steps = cw.inspect_run(run.directory)["steps"]
    assert steps["study/suite/alpha/check"]["state"] == "succeeded"
    assert len(steps) == 6


def test_failed_model_does_not_block_other_models(tmp_path):
    root = tmp_path / "models"
    model(root / "a", "a")
    model(root / "b", "b")
    (root / "a/value").unlink()
    run = cw.conduct(suite(root, max_parallel=1), directory=tmp_path / "run")
    assert run.status == "failed"
    steps = cw.inspect_run(run.directory)["steps"]
    assert steps["suite/a"]["state"] == "failed"
    assert steps["suite/b"]["state"] == "succeeded"


def test_model_environment_and_explicit_inputs(backend, tmp_path):
    root = tmp_path / "model catalogue"
    external = tmp_path / "external data"
    external.mkdir()
    (external / "mesh.dat").write_text("fine")
    directory = model(
        root / "source",
        "high resolution",
        f"""inputs:
  - source: {external}/*.dat
    glob: true
    destination: inputs
  - source: value
    destination: inputs/label
""",
    )
    (directory / "extra").write_text("not requested")
    task = cw.Task(
        name="read",
        commands=[
            'test "$CW_MODEL_NAME" = "$(cat "$CW_MODEL_INPUTS/label")"',
            'cat "$CW_MODEL_INPUTS/mesh.dat" > result',
        ],
        outputs=[cw.Output(path="result", contains="fine")],
    )
    simulation = cw.Workflow(
        name="simulation", path=Path("custom"), tasks=[cw.Workflow(name="nested", tasks=[task])]
    )
    spec = cw.Suite(name="study", workflow=simulation, directories=[root])
    steps = backend.run(spec)
    assert steps["study/high resolution/nested/read"]["state"] == "succeeded"
    work = backend.work() / "study/high resolution/custom"
    assert (work / "model.yaml").read_bytes() == (directory / "model.yaml").read_bytes()
    assert sorted(item.name for item in (work / "inputs").iterdir()) == ["label", "mesh.dat"]


def test_simulated_cancellation_closes_model_admission(site):
    root = site / "models"
    model(root / "a", "a")
    model(root / "b", "b")
    spec = suite(root, max_parallel=1, scheduler=cw.SlurmScheduler())
    run = cw.conduct(spec, directory=site / "run", shared_directory=site / "shared")
    steps = cw.inspect_run(run.directory)["steps"]
    job = steps["suite/a/prepare"]["job_id"]
    assert job and not steps["suite/b/prepare"]["job_id"]
    assert cw.cancel(run.directory).status == "cancelling"
    (site / "history").write_text(f"{job}|CANCELLED\n")
    cw.reconcile(run.directory, apply=True)
    data = cw.inspect_run(run.directory)
    assert data["status"] == "cancelled"
    assert not data["steps"]["suite/b/prepare"]["job_id"]


def test_nested_suite_inherits_scheduler_and_stages_prior_outputs(tmp_path):
    root = tmp_path / "models"
    model(root / "case", "case")
    setup = cw.Task(
        name="setup", commands=["echo ready > shared"], outputs=[cw.Output(path="shared")]
    )
    spec = suite(root, inputs=[cw.Input(producer="study/setup", source="shared")])
    scheduler = cw.BashScheduler(name="site", wallclock=120)
    study = cw.Workflow(name="study", scheduler=scheduler, tasks=[setup, spec])
    steps = cw.resolve(study)
    assert steps["study/suite/case/prepare"].scheduler == scheduler
    run = cw.conduct(study, directory=tmp_path / "run")
    assert run.status == "succeeded"
    assert (run.directory / "work/study/suite/shared").read_text() == "ready\n"


def test_snapshot_captures_selection_and_decodes_without_catalogue(tmp_path):
    source = model(tmp_path / "case", "alpha", "tags: [test]")
    spec = suite(tmp_path, names=["alpha"], keywords=["test"], keyword_logic="or")
    study = cw.Workflow(name="study", tasks=[spec])
    data = store.snapshot(study, {}, cw.resolve(study))
    record = json.loads(data)["suites"]["study/suite"]
    assert record["names"] == ["alpha"]
    assert record["keywords"] == ["test"] and record["keyword_logic"] == "or"
    (selected,) = record["models"]
    assert selected["name"] == selected["key"] == "alpha"
    assert selected["directory"] == str(source)
    definition = source / "model.yaml"
    assert selected["digest"] == hashlib.sha256(definition.read_bytes()).hexdigest()
    definition.unlink()
    workflow, steps = store.decode(data, store.digest(data))
    assert type(workflow.tasks[0]) is cw.Workflow
    assert type(steps["study/suite"]) is cw.Workflow
    assert steps["study/suite/alpha/check"].inputs[0].producer == "study/suite/alpha/prepare"


def test_invalid_internal_producer_prevents_build(tmp_path):
    model(tmp_path / "case", "case")
    task = cw.Task(
        name="solve",
        commands=["true"],
        inputs=[cw.Input(producer="template/missing", source="value")],
    )
    spec = cw.Suite(
        name="suite", directories=[tmp_path], workflow=cw.Workflow(name="template", tasks=[task])
    )
    with pytest.raises(ValueError, match="missing"):
        spec.build()
    assert not spec.tasks


def test_late_model_input_conflict_prevents_build(tmp_path):
    model(tmp_path / "a", "first")
    model(tmp_path / "b", "last", "inputs: [{source: value, destination: prepare}]")
    spec = suite(tmp_path)
    with pytest.raises(ValueError):
        spec.build()
    assert not spec.tasks


def test_database_override_preserves_auto_built_selection(tmp_path):
    root = tmp_path / "models"
    model(root / "a", "alpha")
    spec = suite(root)
    database = cw.Database(path=tmp_path / "state.sqlite")
    run = cw.conduct(spec, directory=tmp_path / "run", database=database)
    assert run.status == "succeeded" and database.path.is_file()
    assert names(spec.tasks) == ["alpha"]
    model(root / "b", "beta")
    spec.build()
    assert names(spec.tasks) == ["alpha"]
    assert spec.database is None
