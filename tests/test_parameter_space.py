"""Static grid expansion through the resolver and both execution backends."""

import json
from itertools import product

import pytest
from test_slurm_runs import launch

import common_workflows as cw
from common_workflows import store


def grid(**kwargs):
    return cw.ParameterSpace(
        name="study",
        template=cw.Task(
            name="solve",
            commands=['printf "%s %s" "$CW_PARAM_MESH" "$CW_PARAM_SEED" > answer'],
            outputs=[cw.Output(path="answer", min_size=1)],
        ),
        axes={
            "mesh": cw.Parametrisation(values=["coarse", "fine"]),
            "seed": cw.Parametrisation(values=[1, 2, 3]),
        },
        **kwargs,
    )


def test_grid_order_snapshot_and_local_execution(tmp_path):
    space = grid(max_parallel=2)
    expected = [
        {"key": f"case-{index}", "values": {"mesh": mesh, "seed": seed}}
        for index, (mesh, seed) in enumerate(product(["coarse", "fine"], [1, 2, 3]), 1)
    ]

    space.build()
    children = space.model_dump()
    space.build()
    assert space.model_dump() == children
    steps = cw.resolve(space)
    assert list(steps) == ["study", *(f"study/{row['key']}" for row in expected)]
    data = store.snapshot(space, {}, steps)
    assert json.loads(data)["parameter_spaces"]["study"] == {
        "axes": ["mesh", "seed"],
        "combinations": expected,
    }
    workflow, decoded = store.decode(data, store.digest(data))
    assert type(workflow) is cw.Workflow
    assert list(decoded) == list(steps)

    run = cw.conduct(space, directory=tmp_path / "run")
    assert run.status == "succeeded"
    for row in expected:
        answer = run.directory / "work" / "study" / row["key"] / "answer"
        assert answer.read_text() == f"{row['values']['mesh']} {row['values']['seed']}"


@pytest.mark.parametrize(
    "axes",
    [
        {},
        {"seed": cw.Parametrisation(values=[1]), "SEED": cw.Parametrisation(values=[2])},
        {
            "mesh": cw.Parametrisation(values=[{"key": "coarse", "file": "mesh"}]),
            "mesh_file": cw.Parametrisation(values=["other"]),
        },
        {
            "first": cw.Parametrisation(values=["work"], bindings={"path": "value"}),
            "second": cw.Parametrisation(values=["other"], bindings={"path": "value"}),
        },
    ],
)
def test_rejects_missing_axes_and_collisions(axes):
    task = cw.Task(name="solve", commands=["true"])
    with pytest.raises(ValueError):
        cw.resolve(cw.ParameterSpace(name="study", template=task, axes=axes))


def test_rejects_excessive_product():
    task = cw.Task(name="solve", commands=["true"])
    with pytest.raises(ValueError):
        cw.resolve(
            cw.ParameterSpace(
                name="study",
                template=task,
                axes={
                    "mesh": cw.Parametrisation(values=list(range(100))),
                    "seed": cw.Parametrisation(values=list(range(100))),
                },
            )
        )


def test_size_budget_counts_template_descendants_and_surrounding_steps():
    task = cw.Task(name="solve", commands=["true"])
    space = cw.ParameterSpace(
        name="study",
        template=cw.Workflow(name="template", tasks=[task]),
        axes={"seed": cw.Parametrisation(values=list(range(4999)))},
    )
    # The space alone occupies 9,999 steps. The parent and its sibling add two.
    with pytest.raises(ValueError):
        cw.resolve(cw.Workflow(name="outer", tasks=[space, task]))


def test_depth_budget_counts_surrounding_steps():
    root = grid()
    for index in range(31):
        root = cw.Workflow(name=f"outer-{index}", tasks=[root])

    with pytest.raises(ValueError, match="depth"):
        cw.resolve(root)


def test_nested_template_rebases_producers_and_binds_descendant(tmp_path):
    template = cw.Workflow(
        name="template",
        tasks=[
            cw.Task(
                name="prepare",
                commands=['printf "%s" "$CW_PARAM_FILE" > first', "printf other > second"],
                outputs=[cw.Output(path="first"), cw.Output(path="second")],
            ),
            cw.Workflow(
                name="check",
                tasks=[
                    cw.Task(
                        name="copy",
                        inputs=[
                            cw.Input(
                                producer="template/prepare", source="first", destination="input"
                            )
                        ],
                        commands=["cp input answer"],
                        outputs=[cw.Output(path="answer")],
                    )
                ],
            ),
        ],
    )
    space = cw.ParameterSpace(
        name="study",
        template=template,
        axes={
            "file": cw.Parametrisation(
                values=["first", "second"], bindings={"check/copy:inputs.0.source": "value"}
            )
        },
    )
    workflow = cw.Workflow(name="outer", tasks=[space])
    steps = cw.resolve(workflow)
    for key in ("case-1", "case-2"):
        address = f"outer/study/{key}"
        assert steps[f"{address}/check/copy"].inputs[0].producer == f"{address}/prepare"

    run = cw.conduct(workflow, directory=tmp_path / "run")
    assert run.status == "succeeded"
    workspace = run.directory / "work/outer/study"
    assert (workspace / "case-1/check/copy/answer").read_text() == "first"
    assert (workspace / "case-2/check/copy/answer").read_text() == "other"
    assert template.tasks[1].tasks[0].inputs[0].producer == "template/prepare"


def test_slurm_admits_combinations_and_keeps_index_mapping(site):
    directory = site / "run"
    shared = site / "shared"
    space = grid(max_parallel=2, scheduler=cw.SlurmScheduler())
    assert cw.conduct(space, directory=directory, shared_directory=shared).status == "running"

    def case_states():
        steps = cw.inspect_run(directory)["steps"]
        return [steps[f"study/case-{index}"] for index in range(1, 7)]

    first, second, *waiting = case_states()
    assert [first["job_id"], second["job_id"]] == ["91_0", "91_1"]
    assert all(row["job_id"] is None for row in waiting)
    index = shared / "batches" / first["batch_token"] / "index.json"
    original_mapping = index.read_text()
    assert [row["address"] for row in json.loads(original_mapping)] == [
        "study/case-1",
        "study/case-2",
    ]

    launch(site, 91, 1)
    (site / "queue").write_text("91_0|RUNNING\n")
    (site / "history").write_text("91_1|COMPLETED\n")
    cw.reconcile(directory, apply=True)
    first, second, third, *waiting = case_states()
    assert first["state"] == "running"
    assert second["state"] == "succeeded"
    assert third["job_id"] == "92"
    assert all(row["job_id"] is None for row in waiting)
    assert index.read_text() == original_mapping
    workspace = shared / "work/study"
    assert (workspace / "case-2/answer").read_text() == "coarse 2"

    launch(site, 91, 0)
    assert (workspace / "case-1/answer").read_text() == "coarse 1"
    (site / "queue").write_text("")
    history = site / "history"
    with history.open("a") as records:
        records.write("91_0|COMPLETED\n")
    cw.reconcile(directory, apply=True)
    for _ in range(3):
        for row in reversed(case_states()):
            if row["state"] == "submitted":
                job, _, index = row["job_id"].partition("_")
                launch(site, job, index or None)
                with history.open("a") as records:
                    records.write(f"{row['job_id']}|COMPLETED\n")
        cw.reconcile(directory, apply=True)
    assert cw.inspect_run(directory)["status"] == "succeeded"
    assert [(workspace / f"case-{index}/answer").read_text() for index in range(1, 7)] == [
        "coarse 1",
        "coarse 2",
        "coarse 3",
        "fine 1",
        "fine 2",
        "fine 3",
    ]


def test_space_inside_suite_template_is_frozen_in_snapshot(tmp_path):
    model = tmp_path / "catalogue" / "model"
    model.mkdir(parents=True)
    (model / "model.yaml").write_text("name: alpha\n")
    space = cw.ParameterSpace(
        name="grid",
        template=cw.Task(
            name="solve",
            commands=['printf "%s" "$CW_PARAM_SEED" > answer'],
            outputs=[cw.Output(path="answer")],
        ),
        axes={"seed": cw.Parametrisation(values=[7, 11])},
    )
    suite = cw.Suite(
        name="suite",
        workflow=cw.Workflow(name="template", tasks=[space]),
        directories=[model.parent],
    )
    data = store.snapshot(suite, {}, cw.resolve(suite))
    record = json.loads(data)["suites"]["suite"]["template_parameter_spaces"]["template/grid"]
    assert record == {
        "axes": ["seed"],
        "combinations": [
            {"key": "case-1", "values": {"seed": 7}},
            {"key": "case-2", "values": {"seed": 11}},
        ],
    }
    definition, steps = store.decode(data, store.digest(data))
    address = "suite/alpha/grid/case-2"
    assert steps[address].path.as_posix() == address
    run = cw.conduct(definition, directory=tmp_path / "run")
    assert run.status == "succeeded"
    work = run.directory / "work/suite/alpha/grid"
    assert (work / "case-1/answer").read_text() == "7"
    assert (work / "case-2/answer").read_text() == "11"


def test_late_invalid_combination_publishes_no_children(tmp_path):
    space = cw.ParameterSpace(
        name="study",
        template=cw.Task(name="solve", commands=["true"], scheduler=cw.SlurmScheduler()),
        axes={
            "cores": cw.Parametrisation(
                values=[1, 4], bindings={"scheduler.cpus_per_task": "value"}
            ),
            "work": cw.Parametrisation(values=["ok", "../escape"], bindings={"path": "value"}),
        },
    )
    directory = tmp_path / "run"
    with pytest.raises(ValueError, match="study/case-2"):
        cw.conduct(space, directory=directory)
    assert not directory.exists()
    assert not space.tasks
    space.axes["work"].values[1] = "fixed"
    steps = cw.resolve(space)
    assert steps["study/case-4"].scheduler.cpus_per_task == 4
    assert steps["study/case-4"].path.as_posix() == "study/case-4/fixed"


def test_frozen_grid_keeps_original_choices_and_detects_reordered_tasks():
    space = grid()
    space.build()
    space.axes["seed"].values.clear()
    data = store.snapshot(space, {}, cw.resolve(space))
    saved = json.loads(data)["parameter_spaces"]["study"]["combinations"]
    assert saved[-1]["values"] == {"mesh": "fine", "seed": 3}
    space.tasks.reverse()
    with pytest.raises(ValueError, match="no longer match"):
        cw.resolve(space)
