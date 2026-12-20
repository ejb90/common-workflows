"""Static expansion of one typed parameter axis."""

import subprocess
from pathlib import Path

import pytest

import common_workflows as cw


def test_scalar_choices_run_in_ordered_isolated_workspaces(tmp_path):
    choice = """space ' " $(touch injected) `touch injected` $HOME
another line"""
    template = cw.Task(
        name="solve",
        path="work",
        commands=['printf "%s" "$CW_PARAM_CASE" > result'],
        outputs=[cw.Output(path="result")],
    )
    axis = cw.Parametrisation(values=[choice, 42])

    tasks = axis.expand(template, name="case")
    assert [task.key for task in tasks] == ["case-1", "case-2"]
    assert [task.path for task in tasks] == [Path("case-1/work"), Path("case-2/work")]
    assert axis.expand(template, name="case") == tasks

    directory = tmp_path / "run"
    workflow = cw.Workflow(name="study", mode="parallel", tasks=tasks)
    run = cw.conduct(workflow, directory=directory)
    assert run.status == "succeeded"
    workspace = directory / "work/study"
    assert (workspace / "case-1/work/result").read_text() == choice
    assert (workspace / "case-2/work/result").read_text() == "42"
    assert not list(directory.rglob("injected"))


def test_record_bindings_preserve_correlated_values_and_template():
    template = cw.Task(
        name="solve",
        commands=['printf "%s\\n" "$CW_PARAM_CASE" "$CW_PARAM_CASE_MESH"'],
        path="work",
        inputs=[cw.Input(source="template.mesh", destination="mesh")],
        outputs=[cw.Output(path="result", min_size=1)],
        scheduler=cw.SlurmScheduler(cpus_per_task=1, wallclock=61),
    )
    original = template.model_dump()
    axis = cw.Parametrisation(
        values=[
            {"key": "small", "mesh": "coarse.mesh", "cores": 2},
            {"key": "large", "mesh": "fine.mesh", "cores": 8},
        ],
        bindings={
            "inputs.0.source": "mesh",
            "path": "mesh",
            "outputs.0.path": "mesh",
            "scheduler.cpus_per_task": "cores",
        },
    )

    small, large = axis.expand(template, name="case")

    assert [small.key, large.key] == ["small", "large"]
    assert [small.path, large.path] == [Path("small/coarse.mesh"), Path("large/fine.mesh")]
    assert [small.inputs[0].source, large.inputs[0].source] == [
        Path("coarse.mesh").resolve(),
        Path("fine.mesh").resolve(),
    ]
    assert small.inputs[0].destination == large.inputs[0].destination == Path("mesh")
    assert [small.outputs[0].path, large.outputs[0].path] == [
        Path("coarse.mesh"),
        Path("fine.mesh"),
    ]
    assert small.outputs[0].min_size == large.outputs[0].min_size == 1
    assert isinstance(small.scheduler, cw.SlurmScheduler)
    assert isinstance(large.scheduler, cw.SlurmScheduler)
    assert [small.scheduler.cpus_per_task, large.scheduler.cpus_per_task] == [2, 8]
    assert [small.scheduler.requested_seconds, large.scheduler.requested_seconds] == [61, 61]
    assert [small.scheduler.wallclock, large.scheduler.wallclock] == [120, 120]
    assert template.model_dump() == original
    result = subprocess.run(
        ["bash", "-ec", "\n".join(small.commands)], check=True, capture_output=True, text=True
    )
    assert result.stdout == "small\ncoarse.mesh\n"


@pytest.mark.parametrize(
    ("values", "bindings"),
    [
        ([], {}),
        ([{"key": "same"}, {"key": "same"}], {}),
        ([{"key": "../outside"}], {}),
        ([{"key": "small", "mesh": "coarse"}, {"key": "large"}], {"path": "mesh"}),
        ([{"key": "small", "mesh-file": "a", "mesh_file": "b"}], {}),
        ([{"key": "small", "mesh": "a", "MESH": "b"}], {}),
        (["2"], {"scheduler.cpus_per_task": "value"}),
        (["../outside"], {"path": "value"}),
        (["/outside"], {"outputs.0.path": "value"}),
        (["mesh"], {"inputs.1.source": "value"}),
        (["mesh"], {"scheduler.invalid_field": "value"}),
    ],
)
def test_invalid_axis_rejected_before_execution(values, bindings):
    template = cw.Task(
        name="solve",
        commands=["true"],
        inputs=[cw.Input(source="input")],
        outputs=[cw.Output(path="output")],
        scheduler=cw.SlurmScheduler(),
    )
    original = template.model_dump()

    with pytest.raises(ValueError):
        cw.Parametrisation(values=values, bindings=bindings).expand(template, name="case")

    assert template.model_dump() == original


def test_source_binding_updates_only_implicit_destinations():
    template = cw.Task(
        name="solve",
        commands=["true"],
        inputs=[
            cw.Input(source="original.mesh"),
            cw.Input(source="other.mesh", destination="other.mesh"),
        ],
    )
    axis = cw.Parametrisation(
        values=[{"key": "small", "mesh": "models/coarse.mesh", "other": "models/aux.mesh"}],
        bindings={"inputs.0.source": "mesh", "inputs.1.source": "other"},
    )

    (task,) = axis.expand(template, name="case")

    assert [item.destination for item in task.inputs] == [
        Path("coarse.mesh"),
        Path("other.mesh"),
    ]
    assert [item.destination for item in template.inputs] == [
        Path("original.mesh"),
        Path("other.mesh"),
    ]


def test_mutated_record_field_is_revalidated():
    template = cw.Task(name="solve", commands=["true"])
    axis = cw.Parametrisation(values=[{"key": "small"}])
    record = axis.values[0]
    assert isinstance(record, dict)
    record["mesh; touch injected"] = "coarse"

    with pytest.raises(ValueError, match="invalid parameter field name"):
        axis.expand(template, name="case")


@pytest.mark.parametrize(
    ("bindings", "values", "layout"),
    [
        ({"scheduler.nodes": "value"}, [3], (3, 6, 2)),
        ({"scheduler.ntasks": "value"}, [8], (2, 8, 4)),
        (
            {"scheduler.ntasks": "total", "scheduler.ntasks_per_node": "per_node"},
            [{"key": "wide", "total": 12, "per_node": 3}],
            (4, 12, 3),
        ),
    ],
)
def test_resource_binding_recomputes_slurm_layout(bindings, values, layout):
    template = cw.Task(
        name="solve", commands=["true"], scheduler=cw.SlurmScheduler(nodes=2, ntasks_per_node=2)
    )
    (task,) = cw.Parametrisation(values=values, bindings=bindings).expand(template, name="size")
    profile = task.scheduler
    assert (profile.nodes, profile.ntasks, profile.ntasks_per_node) == layout
