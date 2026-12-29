import json
from pathlib import Path

import pytest
from click import unstyle
from click.testing import CliRunner

from common_workflows import resolve, slurm
from common_workflows.cli import main
from common_workflows.specification import load_spec


def write(path: Path, contents: str) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(contents, encoding="utf-8")
    return path


def test_layered_python_and_yaml_grids_preview_and_run(tmp_path, monkeypatch):
    python = write(
        tmp_path / "grid.py",
        """
import builtins

from common_workflows import ParameterSpace, Parametrisation, Task

builtins.record_parameter_definition()
if __name__ == "__main__":
    raise AssertionError("The main guard ran")

workflow = ParameterSpace(
    name="study",
    template=Task(
        name="solve",
        commands=['printf "%s %s %s" "$CW_PARAM_MESH" "$CW_PARAM_SEED" "$CW_PARAM_MODE" > answer'],
        outputs=[{"path": "answer"}],
    ),
    axes={
        "mesh": Parametrisation(values=["coarse", "fine"]),
        "seed": Parametrisation(values=[1, 2]),
    },
)
""",
    )
    yaml = write(
        tmp_path / "grid.yaml",
        """
tasks:
  solve:
    commands: ['printf "%s %s %s" "$CW_PARAM_MESH" "$CW_PARAM_SEED" "$CW_PARAM_MODE" > answer']
    outputs: [{path: answer}]
parameter_space:
  name: study
  template: solve
  axes:
    mesh: {values: [coarse, fine]}
    seed: {values: [1, 2]}
""",
    )
    replace = write(tmp_path / "replace.yaml", "parameter_space: {axes: {seed: {values: [3, 4]}}}")
    append = write(
        tmp_path / "append.yaml", "parameter_space: {axes: {mode: {values: [fast, slow]}}}"
    )
    imports = []
    monkeypatch.setattr(
        "builtins.record_parameter_definition", lambda: imports.append(True), raising=False
    )

    actual, _ = load_spec(replace, append, python=f"{python}:workflow")
    expected, _ = load_spec(yaml, replace, append)
    assert resolve(actual) == resolve(expected)
    assert len(imports) == 1

    cli = CliRunner()
    overlays = ["--spec", str(replace), "--spec", str(append)]
    choices = [
        {"mesh": mesh, "seed": seed, "mode": mode}
        for mesh in ("coarse", "fine")
        for seed in (3, 4)
        for mode in ("fast", "slow")
    ]
    combinations = [
        {"key": f"case-{index}", "address": f"study/case-{index}", "values": values}
        for index, values in enumerate(choices, 1)
    ]
    for index, (source, base) in enumerate(
        [(yaml, ["--spec", str(yaml)]), (python, ["--python", f"{python}:workflow"])], 1
    ):
        run_dir = tmp_path / f"run-{index}"
        command = ["conduct", *base, *overlays, "--directory", str(run_dir)]
        before = sorted(tmp_path.rglob("*"))
        result = cli.invoke(main, [*command, "--dry-run"])
        assert result.exit_code == 0, result.output
        assert sorted(tmp_path.rglob("*")) == before

        preview = json.loads(result.output)
        assert preview["steps"] == ["study", *(row["address"] for row in combinations)]
        assert preview["parameter_spaces"]["study"] == {
            "axes": ["mesh", "seed", "mode"],
            "count": 8,
            "sources": {"mesh": str(source), "seed": str(replace), "mode": str(append)},
            "combinations": combinations,
        }

        result = cli.invoke(main, command)
        assert result.exit_code == 0, result.output
        for row in combinations:
            output = run_dir / "work" / row["address"] / "answer"
            values = row["values"]
            assert output.read_text() == f"{values['mesh']} {values['seed']} {values['mode']}"
    assert len(imports) == 3


def test_nested_space_rebases_external_choices_against_their_layer(tmp_path):
    spec = write(
        tmp_path / "base" / "root.yaml",
        """
tasks:
  read:
    inputs: [{source: default.txt, destination: staged.txt}]
    commands: ['cat staged.txt > answer', 'printf " [%s]" "$CW_PARAM_FILE" >> answer']
    outputs: [{path: answer}]
workflows:
  template: {tasks: [read]}
workflow:
  name: root
  tasks:
    - parameter_space:
        name: study
        template: template
        axes:
          file:
            values: [original.txt]
            bindings: {'read:inputs.0.source': value}
""",
    )
    overlay = write(
        tmp_path / "overlay" / "values.yaml",
        """
workflow:
  tasks:
    - parameter_space:
        name: study
        template: template
        axes:
          file:
            values: [provided.txt]
            bindings: {'read:inputs.0.source': value}
""",
    )
    source = write(overlay.parent / "provided.txt", "data")
    write(spec.parent / source.name, "wrong")
    workflow, _ = load_spec(spec, overlay)
    steps = resolve(workflow)
    address = "root/study/case-1/read"
    assert steps[address].inputs[0].source == source

    run_dir = tmp_path / "run"
    cli = CliRunner()
    command = ["conduct", "--spec", str(spec), "--spec", str(overlay), "--directory", str(run_dir)]
    preview = cli.invoke(main, [*command, "--dry-run"])
    assert preview.exit_code == 0, preview.output
    space = json.loads(preview.output)["parameter_spaces"]["root/study"]
    assert space["sources"] == {"file": str(overlay)}
    assert space["combinations"] == [
        {"key": "case-1", "address": "root/study/case-1", "values": {"file": "provided.txt"}}
    ]
    assert not run_dir.exists()
    result = cli.invoke(main, command)
    assert result.exit_code == 0, result.output
    assert (run_dir / "work" / address / "answer").read_text() == "data [provided.txt]"


@pytest.mark.parametrize(
    ("specification", "message"),
    [
        ("tasks: {task: {commands: [echo ok]}}", "root|workflow"),
        (
            (
                "workflow: {tasks: [task]}\n"
                "parameter_space: {template: task, axes: {seed: {values: [1]}}}"
            ),
            "root|workflow",
        ),
        (
            "parameter_space: {template: missing, axes: {seed: {values: [1]}}}",
            "missing",
        ),
        (
            (
                "tasks: {task: {commands: [echo ok]}}\n"
                "parameter_space:\n"
                "  template: task\n"
                "  axes: {seed: {values: [1], bindings: {unknown: value}}}"
            ),
            "unknown",
        ),
        (
            (
                "workflows: {loop: {tasks: [{parameter_space: {template: loop, axes: {seed: {values: [1]}}}}]}}\n"
                "parameter_space: {template: loop, axes: {seed: {values: [1]}}}"
            ),
            "recursive",
        ),
    ],
)
def test_invalid_parameter_specifications(tmp_path, specification, message):
    spec = write(tmp_path / "invalid.yaml", specification)
    with pytest.raises(ValueError, match=message):
        workflow, _ = load_spec(spec)
        resolve(workflow)


def test_slurm_parameter_preview_does_not_submit_or_create_run(tmp_path, monkeypatch):
    spec = write(
        tmp_path / "pilot.yaml",
        """
schedulers:
  batch: {backend: slurm, wallclock: 60}
parameter_space:
  name: pilot
  template:
    name: run
    scheduler: batch
    commands: [echo pilot]
  axes:
    seed: {values: [17]}
""",
    )

    def fail_scheduler(*args, **kwargs):
        pytest.fail("Preview contacted the scheduler")

    monkeypatch.setattr(slurm, "_run", fail_scheduler)
    monkeypatch.setattr(slurm, "preflight", fail_scheduler)
    before = sorted(tmp_path.rglob("*"))
    result = CliRunner().invoke(
        main,
        [
            "conduct",
            "--spec",
            str(spec),
            "--dry-run",
            "--directory",
            str(tmp_path / "run"),
            "--shared-directory",
            str(tmp_path / "shared"),
        ],
    )
    assert result.exit_code == 0, result.output
    assert json.loads(result.output)["steps"] == ["pilot", "pilot/case-1"]
    assert sorted(tmp_path.rglob("*")) == before


def test_python_suite_preview_places_each_grid_and_preserves_requested_time(tmp_path):
    model = tmp_path / "models" / "alpha"
    write(model / "model.yaml", "name: alpha")
    script = write(
        tmp_path / "study.py",
        """
from pathlib import Path
from common_workflows import ParameterSpace, Parametrisation, SlurmScheduler, Suite, Task, Workflow

print("loading the study")
grid = ParameterSpace(
    name="grid", template=Task(name="solve", commands=["true"], scheduler=SlurmScheduler(wallclock=61)),
    axes={"seed": Parametrisation(values=[7])},
)
grid.build()
study = Suite(name="models", directories=[Path(__file__).parent / "models"],
              workflow=Workflow(name="template", tasks=[grid]))
""",
    )
    reference = f"{script}:study"
    workflow, _ = load_spec(python=reference)
    assert resolve(workflow)["models/alpha/grid/case-1"].scheduler.requested_seconds == 61
    preview = CliRunner().invoke(main, ["conduct", "--python", reference, "--dry-run"])
    assert preview.exit_code == 0, preview.output
    assert "loading the study" in preview.stderr
    payload = json.loads(preview.stdout)
    space = payload["parameter_spaces"]["models/alpha/grid"]
    assert space["combinations"][0]["address"] == "models/alpha/grid/case-1"
    assert space["sources"] == {"seed": str(script)}


@pytest.mark.parametrize("reference", ["file.py", "file.py:missing", "file.py:invalid"])
def test_invalid_python_definition_reports_cli_error(tmp_path, reference):
    write(tmp_path / "file.py", "invalid = 1")
    result = CliRunner().invoke(main, ["conduct", "--python", str(tmp_path / reference)])
    assert result.exit_code == 1
    assert "╭─ Error" in unstyle(result.output)
