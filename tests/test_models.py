import sys
from datetime import timedelta
from pathlib import Path
from types import SimpleNamespace

import pytest
from pydantic import ValidationError

from common_workflows import conduct, models
from common_workflows.models import (
    BashScheduler,
    Input,
    Output,
    Task,
    Workflow,
    resolve,
    warnings_for,
)

requires_t_strings = pytest.mark.skipif(sys.version_info < (3, 14), reason="requires t-strings")


@requires_t_strings
def test_native_templates_render_and_snapshot_paths(tmp_path: Path) -> None:
    # Keep the test module importable on 3.12 and 3.13.
    cfg = SimpleNamespace(directory="cases", index=4)
    task_path = eval("t'{cfg.directory}/step{cfg.index:02d}'", {"cfg": cfg})
    cfg.directory = "changed"
    source = tmp_path / "input.txt"
    source.write_text("ready\n")
    task = Task(
        name="step1",
        path=task_path,
        inputs=[
            Input(
                source=eval("t'{source}'", {"source": source}),
                destination=eval("t'in/{name!s}.txt'", {"name": "data"}),
            )
        ],
        commands=["cat in/data.txt > result.txt"],
        outputs=[Output(path=eval("t'result.txt'"))],
    )
    workflow = Workflow(name="root", path=eval("t'work'"), tasks=[task])
    assert task.path == Path("cases/step04")
    assert resolve(Workflow.model_validate_json(workflow.model_dump_json())) == resolve(workflow)
    run = conduct(workflow, directory=tmp_path / "run")
    assert run.status == "succeeded"
    assert (run.directory / "work/work/cases/step04/result.txt").read_text() == "ready\n"


@requires_t_strings
def test_template_paths_still_reject_traversal() -> None:
    invalid = eval("t'{parent}/file'", {"parent": ".."})
    for factory in (
        lambda: Task(name="step", path=invalid, commands=["true"]),
        lambda: Input(source="file", destination=invalid),
        lambda: Input(source=invalid, producer="root/step"),
        lambda: Output(path=invalid),
    ):
        with pytest.raises(ValidationError, match="relative path inside the workspace"):
            factory()


@pytest.mark.parametrize(
    ("value", "seconds"),
    [
        (10, 10),
        (1.2, 2),
        (timedelta(microseconds=1), 1),
        ("1-00:00:01", 86401),
        ("26:00:00", 93600),
        ("7.9", 8),
        (None, None),
    ],
)
def test_wallclock(value, seconds):
    assert BashScheduler(wallclock=value).wallclock == seconds


@pytest.mark.parametrize(
    "value", [0, -1, "", "00:62:00", "1-24:00:00", float("nan"), float("inf"), False]
)
def test_invalid_wallclock(value):
    with pytest.raises(ValidationError):
        BashScheduler(wallclock=value)


def test_reuse_and_roundtrip():
    task = Task(name="solve", commands=["echo hi"])
    local = BashScheduler(wallclock=60)
    short = BashScheduler(wallclock=5)
    root = Workflow(
        name="example",
        scheduler=local,
        path="workspace",
        tasks=[
            Workflow(name="scenario", key="a", tasks=[task]),
            Workflow(name="scenario", key="b", scheduler=short, tasks=[task]),
        ],
    )
    steps = resolve(root)
    assert steps == resolve(Workflow.model_validate_json(root.model_dump_json()))
    assert list(steps) == [
        "example",
        "example/a",
        "example/a/solve",
        "example/b",
        "example/b/solve",
    ]
    left, right = steps["example/a/solve"], steps["example/b/solve"]
    assert left.path == Path("workspace/a/solve")
    assert left.scheduler == local
    assert right.path == Path("workspace/b/solve")
    assert right.scheduler == short
    assert left is not right
    assert task.scheduler is None and task.path is None


@pytest.mark.parametrize("path", [".", "", "..", "a/../../b", "/tmp", "a\0b"])
def test_workspace_path_safety(path):
    with pytest.raises(ValidationError):
        Output(path=path)
    with pytest.raises(ValidationError):
        Input(source="ok", destination=path)
    with pytest.raises(ValidationError):
        Input(source=path, producer="root/task")
    with pytest.raises(ValidationError):
        Task(name="step", commands=["true"], path=path)


def test_external_input_is_bound_at_construction(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    item = Input(source="a/b")
    assert item.source == tmp_path / "a/b"
    assert item.destination == Path("b")


@pytest.mark.parametrize(
    "factory",
    [
        lambda: Task(name="bad/key", commands=["true"]),
        lambda: Task(name="bad", key="..", commands=["true"]),
        lambda: Task(name="bad", commands=[" "]),
        lambda: Task(name="bad", commands=["true"], extra="field"),
        lambda: Task(name="bad", commands=["true"], scheduler={"nodes": 2}),
        lambda: Workflow(name="bad", tasks=[]),
        lambda: Output(path="log", min_size=-1),
        lambda: Output(path="log", kind="directory", contains="x"),
        lambda: BashScheduler(backend="slurm"),
    ],
)
def test_invalid_definitions(factory):
    with pytest.raises(ValidationError):
        factory()


def test_conflicting_paths_and_keys():
    task = Task(name="x", commands=["true"])
    with pytest.raises(ValidationError, match="duplicate step key"):
        Workflow(name="root", tasks=[task, task])
    with pytest.raises(ValidationError, match="conflicting destinations"):
        Workflow(name="root", tasks=[task, Task(name="y", path="x/y", commands=["true"])])
    with pytest.raises(ValidationError, match="conflicting destinations"):
        Workflow(name="root", inputs=[Input(source="x")], tasks=[task])
    with pytest.raises(ValidationError, match="conflicting destinations"):
        Task(name="x", commands=["true"], inputs=[Input(source="f")], outputs=[Output(path="f")])


def test_nested_producer_order():
    mesh = Task(name="mesh", commands=["true"], outputs=[Output(path="data", kind="directory")])
    prep = Workflow(name="prep", mode="parallel", tasks=[mesh])
    solve = Task(
        name="solve", commands=["true"], inputs=[Input(source="data/f", producer="w/prep/mesh")]
    )
    group = Workflow(name="group", mode="parallel", tasks=[solve])
    resolve(Workflow(name="w", tasks=[prep, group]))
    with pytest.raises(ValueError, match="not guaranteed"):
        resolve(Workflow(name="w", tasks=[prep, group], mode="parallel"))
    with pytest.raises(ValueError, match="not guaranteed"):
        resolve(Workflow(name="w", tasks=[group, prep]))


@pytest.mark.parametrize(
    ("producer", "error"),
    [
        ("w/missing", "unknown producer"),
        ("w", "not guaranteed"),
        ("w/b", "not guaranteed"),
        ("w/a", "does not declare"),
    ],
)
def test_invalid_producers(producer, error):
    first = Task(name="a", commands=["true"])
    second = Task(name="b", commands=["true"], inputs=[Input(source="f", producer=producer)])
    with pytest.raises(ValueError, match=error):
        resolve(Workflow(name="w", tasks=[first, second]))


def test_validation_before_snapshot(monkeypatch):
    task = Task(name="t", commands=["true"])
    root = Workflow(name="w", tasks=[task], success="none")
    assert warnings_for(root) == ["w: stop on failure overrides success=none"]
    task.commands.clear()
    with pytest.raises(ValidationError):
        resolve(root)
    task.commands.append("true")
    monkeypatch.setattr(models, "MAX_STEPS", 1)
    with pytest.raises(ValueError, match="size"):
        resolve(root)
    monkeypatch.setattr(models, "MAX_STEPS", 10_000)
    root.tasks.append(root)
    with pytest.raises(ValueError, match="depth"):
        resolve(root)
