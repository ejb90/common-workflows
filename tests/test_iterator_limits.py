"""Boundary conditions for dynamically admitted evaluation trees."""

from pathlib import Path

import pytest

from common_workflows import (
    Bisection,
    CheckpointInput,
    Input,
    Iterator,
    IteratorInput,
    Observation,
    Output,
    Retry,
    Task,
    Workflow,
    conduct,
    inspect_run,
    resolve,
)
from common_workflows.models import MAX_DEPTH, MAX_STEPS

ZERO = """echo '{"version":1,"measurements":{"y":0}}' > metrics.json"""


def fit(*, command=ZERO, target=0, budget=1, **kwargs):
    return Iterator(
        name="fit",
        body=Task(
            name="solve",
            commands=[command],
            inputs=[IteratorInput(from_iterator="candidate", destination="input.json")],
            outputs=[Output(path="metrics.json")],
            **kwargs,
        ),
        observation=Observation(producer="solve", source="metrics.json", measurement="y"),
        strategy=Bisection(parameter="x", lower=0, upper=4, target=target, atol=0.001),
        max_evaluations=budget,
    )


def test_first_evaluation_with_checkpoint_retry_keeps_frozen_input(tmp_path: Path):
    search = fit(
        command="cp input.json checkpoint && exit 75",
        checkpoints={"progress": Output(path="checkpoint")},
        retry=Retry(
            max_attempts=2,
            inputs=[CheckpointInput(checkpoint="progress", destination="seed")],
            commands=["cmp seed input.json", ZERO],
        ),
    )
    run = conduct(Workflow(name="study", tasks=[search]), directory=tmp_path / "run")
    assert run.status == "succeeded"
    [decision] = inspect_run(run.directory)["iterations"]
    assert decision["decision"] == "converged"
    assert decision["evaluation"] == 1


@pytest.mark.parametrize(
    ("command", "reason"), [(ZERO, "exhausted"), ("echo '{}' > metrics.json", "measurements")]
)
def test_unsuccessful_decision_preserves_command_and_blocks_successor(tmp_path, command, reason):
    workflow = Workflow(
        name="study",
        tasks=[fit(command=command, target=1), Task(name="after", commands=["true"])],
    )
    run = conduct(workflow, directory=tmp_path / "run")
    assert run.status == "failed"
    report = inspect_run(run.directory)
    [decision] = report["iterations"]
    assert decision["decision"] == "failed"
    assert reason in decision["detail"]
    assert reason in decision["summary"]
    assert decision["selected_evaluation"] is None
    assert decision["measurements"] == ({"y": 0} if reason == "exhausted" else None)
    assert report["steps"][decision["producer"]]["exit_code"] == 0
    assert report["steps"]["study/after"]["state"] == "skipped"
    assert not (run.directory / "work/study/fit/solution.json").exists()


def test_limits_and_reserved_paths_are_checked_before_staging(tmp_path: Path):
    first = fit(budget=MAX_STEPS // 2)
    second = first.model_copy(update={"key": "second"})
    with pytest.raises(ValueError, match="size"):
        conduct(Workflow(name="study", tasks=[first, second]), directory=tmp_path / "big")
    assert not (tmp_path / "big").exists()
    nested = fit()
    for _ in range(MAX_DEPTH - 1):
        nested = Workflow(name="group", tasks=[nested])
    with pytest.raises(ValueError, match="depth"):
        resolve(nested)
    with pytest.raises(ValueError, match="evaluation"):
        Iterator.model_validate(
            {
                **fit().model_dump(),
                "final_files": {"eval-000001/file": Input(producer="solve", source="metrics.json")},
            }
        )


def test_generated_rows_stay_in_preorder_and_decks_are_private(tmp_path):
    template = tmp_path / "template"
    template.write_text("fixed")
    solve = Task(
        name="solve",
        inputs=[
            IteratorInput(from_iterator="candidate", destination="candidate"),
            Input(source=template),
        ],
        commands=[
            "cat template candidate > deck",
            """python3 -c 'import json; x=json.load(open("candidate"))["parameters"]["x"]; print(json.dumps(dict(version=1,measurements=dict(y=x))))' > metrics.json""",
        ],
        outputs=[Output(path="deck"), Output(path="metrics.json")],
    )
    search = fit(target=4, budget=2).model_copy(update={"body": solve})
    workflow = Workflow(name="study", tasks=[search, Task(name="after", commands=["true"])])
    run = conduct(workflow, directory=tmp_path / "run")
    assert run.status == "succeeded"
    assert list(inspect_run(run.directory)["steps"]) == [
        "study",
        "study/fit",
        "study/fit/eval-000001",
        "study/fit/eval-000002",
        "study/after",
    ]
    root = run.directory / "work/study/fit"
    assert (root / "eval-000001/deck").read_bytes() != (root / "eval-000002/deck").read_bytes()
    assert template.read_text() == "fixed"
