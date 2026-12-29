"""Offline iterator previews and durable, per-evaluation inspection."""

import json
from pathlib import Path

import pytest
from click.testing import CliRunner

import common_workflows as cw
from common_workflows.cli import main


def invoke(*args: str | Path) -> str:
    result = CliRunner().invoke(main, [str(arg) for arg in args])
    assert result.exit_code == 0, result.output
    return result.stdout


@pytest.mark.parametrize(
    "strategy",
    [
        cw.Bisection(parameter="x", lower=0, upper=4, target=0, atol=0.001),
        cw.GoldenSection(parameter="x", lower=0, upper=4, atol=3),
    ],
)
def test_preview_and_history_match_across_definitions(tmp_path, strategy):
    # A constant response finds the first endpoint immediately in bisection.
    # Golden section evaluates further points but selects the earliest minimum.
    command = """echo '{"version":1,"measurements":{"y":0} }' > metrics.json"""
    script = tmp_path / "study.py"
    script.write_text(
        f"""import common_workflows as cw
prepare = cw.Task(name="prepare", commands=["exit 7"],
                  retry=cw.Retry(max_attempts=2, commands=["true"]))
solve = cw.Task(name="solve", commands=[{command!r}], outputs=[cw.Output(path="metrics.json")],
                scheduler=cw.BashScheduler(name="solver"))
fit = cw.Iterator(
    name="fit", body=cw.Workflow(name="simulation", tasks=[prepare, solve]),
    scheduler=cw.BashScheduler(name="base"),
    observation=cw.Observation(producer="solve", source="metrics.json", measurement="y"),
    strategy=cw.{strategy!r}, max_evaluations=4,
    final_files={{"best.json": cw.Input(producer="solve", source="metrics.json")}},
)
workflow = cw.Workflow(name="study", tasks=[fit])
"""
    )
    spec = tmp_path / "study.yaml"
    spec.write_text(
        f"""tasks:
  prepare:
    commands: ["exit 7"]
    retry: {{max_attempts: 2, commands: ["true"]}}
  solve:
    commands: [{json.dumps(command)}]
    outputs: [{{path: metrics.json}}]
    scheduler: {{backend: bash, name: solver}}
workflows:
  simulation: {{tasks: [prepare, solve]}}
iterators:
  fit:
    scheduler: {{backend: bash, name: base}}
    body: simulation
    observation: {{producer: solve, source: metrics.json, measurement: y}}
    strategy: {strategy.model_dump_json()}
    max_evaluations: 4
    final_files:
      best.json: {{producer: solve, source: metrics.json}}
workflow: {{name: study, tasks: [fit]}}
"""
    )
    previews, histories = [], []
    for name, source in [("python", ["--python", f"{script}:workflow"]), ("yaml", [spec])]:
        directory = tmp_path / name
        args = ["conduct", *source, "--directory", directory]
        preview = json.loads(invoke(*args, "--dry-run"))
        compact = invoke(*args, "--dry-run", "--compact")
        assert not directory.exists()
        assert "study/fit" in compact and strategy.method in compact
        assert "prepare" in compact and "solve" in compact
        assert not preview["scripts"] and not preview["array_candidates"]
        assert "eval-" not in json.dumps(preview)
        fit = preview["iterators"]["study/fit"]
        previews.append(fit)
        assert fit["strategy"] == strategy.model_dump()
        assert fit["first_candidate"] == {"id": 1, "parameters": {"x": 0}}
        assert fit["future_candidates"] is None
        assert fit["max_evaluations"] == 4
        assert fit["max_task_executions"] == 8
        assert [task["name"] for task in fit["body"]["tasks"]] == ["prepare", "solve"]
        assert {k: v["name"] for k, v in fit["task_schedulers"].items()} == {
            "prepare": "base",
            "solve": "solver",
        }
        assert fit["observation"] == {
            "producer": "solve",
            "source": "metrics.json",
            "measurement": "y",
        }
        assert fit["final_files"]["best.json"]["producer"] == "solve"
        assert {item["path"] for item in fit["outputs"]} == {"solution.json", "best.json"}

        invoke(*args)
        report = cw.inspect_run(directory)
        assert json.loads(invoke("viz", directory, "--json")) == report
        rows = report["iterations"]
        assert len(rows) == (1 if strategy.method == "bisection" else 4)
        assert all(row["attempt_count"] == 3 for row in rows)
        assert all(row["measurements"] == {"y": 0} for row in rows)
        assert all(row["selected_evaluation"] is None for row in rows[:-1])
        assert rows[-1]["selected_evaluation"] == 1
        assert "converg" in rows[-1]["summary"].lower()
        histories.append([{k: v for k, v in row.items() if k != "attempt"} for row in rows])
    assert previews[0] == previews[1]
    assert histories[0] == histories[1]


def test_single_task_preview_never_launches_work(tmp_path, monkeypatch):
    spec = tmp_path / "study.yaml"
    spec.write_text(
        """tasks:
  probe:
    commands: ["echo '{}' > metrics.json"]
    outputs: [{path: metrics.json}]
iterators:
  fit:
    body: probe
    observation: {producer: probe, source: metrics.json, measurement: y}
    strategy: {method: bisection, parameter: x, lower: -1, upper: 1, target: 0, atol: 0.01}
    max_evaluations: 10
workflow: {name: study, tasks: [fit]}
"""
    )

    def no_launch(*args, **kwargs):
        pytest.fail("Preview launched an external process")

    monkeypatch.setattr("subprocess.Popen", no_launch)
    directory = tmp_path / "run"
    args = ["conduct", spec, "--directory", directory, "--dry-run"]
    fit = json.loads(invoke(*args))["iterators"]["study/fit"]
    assert list(fit["task_schedulers"]) == ["probe"]
    assert fit["max_task_executions"] == 10
    compact = invoke(*args, "--compact")
    assert "x=-1.0" in compact and "unknown" in compact
    assert "10 task executions before retries" in compact
    assert not directory.exists()
