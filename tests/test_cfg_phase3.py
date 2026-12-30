"""Attempt-bound inputs are captured after a claim and frozen for recovery."""

import json
import shlex
import sqlite3
import subprocess
from pathlib import Path

import pytest
from click.testing import CliRunner

import common_workflows as cw
from common_workflows import local
from common_workflows.cli import main
from common_workflows.specification import SpecificationMetadata, load_spec
from common_workflows.store import Store


def definition(tmp_path: Path, *, scheduler: str = "") -> Path:
    path = tmp_path / "workflow.yaml"
    path.write_text(
        f"""
cfg:
  message: {{$env: CW_ATTEMPT_MESSAGE, bind: attempt}}
workflow:
  name: study
  {scheduler}
  tasks:
    - name: solve
      commands: ['printf %s {{{{ cfg.message | shquote }}}} > answer']
      outputs: [{{path: answer}}]
"""
    )
    return path


def frozen_commands(directory: Path) -> list[list[str]]:
    with sqlite3.connect(directory / "run.sqlite") as db:
        saved = db.execute(
            "SELECT specification FROM attempts WHERE address='study/solve' ORDER BY number"
        ).fetchall()
    return [json.loads(row[0])["commands"] for row in saved]


def frozen_bindings(directory: Path) -> list[dict[str, str]]:
    with sqlite3.connect(directory / "run.sqlite") as db:
        saved = db.execute(
            "SELECT binding FROM attempts WHERE address='study/solve' ORDER BY number"
        ).fetchall()
    return [json.loads(row[0]) for row in saved]


def test_preview_marks_provisional_input_and_execution_freezes_shell_quote(tmp_path, monkeypatch):
    spec = definition(tmp_path)
    monkeypatch.setenv("CW_ATTEMPT_MESSAGE", "a 'quote' $dollar")
    metadata = SpecificationMetadata()
    workflow, _ = load_spec(spec, metadata=metadata)
    assert metadata.attempt_inputs == ["CW_ATTEMPT_MESSAGE"]
    assert "{{attempt:CW_ATTEMPT_MESSAGE:shquote}}" in workflow.tasks[0].commands[0]

    runner = CliRunner()
    preview = runner.invoke(main, ["conduct", str(spec), "--dry-run"])
    assert preview.exit_code == 0, preview.output
    data = json.loads(preview.output)
    assert data["attempt_inputs"] == [
        {"name": "CW_ATTEMPT_MESSAGE", "capture": "per_attempt", "status": "provisional"}
    ]
    assert "a 'quote' $dollar" not in json.dumps(data)

    run_dir = tmp_path / "run"
    result = runner.invoke(main, ["conduct", str(spec), "--directory", str(run_dir)])
    assert result.exit_code == 0, result.output
    assert (run_dir / "work/study/solve/answer").read_text() == "a 'quote' $dollar"
    assert frozen_commands(run_dir) == [
        [f"printf %s {shlex.quote('a ' + chr(39) + 'quote' + chr(39) + ' $dollar')} > answer"]
    ]
    assert frozen_bindings(run_dir) == [{"CW_ATTEMPT_MESSAGE": "a 'quote' $dollar"}]


def test_escaped_literal_attempt_marker_is_rejected(tmp_path, monkeypatch):
    monkeypatch.delenv("CW_LITERAL_ONLY", raising=False)
    spec = tmp_path / "literal.yaml"
    spec.write_text(
        "workflow:\n"
        "  name: study\n"
        "  tasks:\n"
        "    - name: solve\n"
        "      commands: [\"printf %s '{{{{attempt:CW_LITERAL_ONLY}}}}' > answer\"]\n"
        "      outputs: [{path: answer}]\n"
    )
    with pytest.raises(ValueError, match="escaped attempt marker is reserved"):
        load_spec(spec)


def test_run_bound_environment_value_cannot_impersonate_attempt_marker(tmp_path, monkeypatch):
    monkeypatch.setenv("CW_RUN_MESSAGE", "{{attempt:CW_LITERAL_ONLY}}")
    spec = tmp_path / "invalid.yaml"
    spec.write_text(
        "cfg: {message: {$env: CW_RUN_MESSAGE}}\n"
        "workflow:\n"
        "  tasks:\n"
        "    - name: solve\n"
        "      commands: ['printf %s {{ cfg.message }} > answer']\n"
    )
    with pytest.raises(ValueError, match="environment value contains a reserved attempt marker"):
        load_spec(spec)


@pytest.mark.parametrize("field", ["name", "outputs", "scheduler"])
def test_structural_field_rejects_attempt_reference(tmp_path, field):
    fields = {
        "name": 'name: "{{ cfg.message }}"',
        "outputs": 'outputs: [{path: "{{ cfg.message }}"}]',
        "scheduler": 'scheduler: {backend: slurm, partition: "{{ cfg.message }}"}',
    }
    spec = tmp_path / "invalid.yaml"
    spec.write_text(
        "cfg: {message: {$env: CW_ATTEMPT_MESSAGE, bind: attempt}}\n"
        "workflow:\n  tasks:\n    - commands: [echo ok]\n"
        + ("      name: solve\n" if field != "name" else "")
        + f"      {fields[field]}\n"
    )
    with pytest.raises(ValueError, match="attempt-bound") as exc:
        load_spec(spec)
    assert str(spec) in str(exc.value)


def test_retry_uses_separate_frozen_inputs_and_stale_callback_does_not_rebind(
    tmp_path, monkeypatch
):
    spec = definition(tmp_path)
    monkeypatch.setenv("CW_ATTEMPT_MESSAGE", "first")
    workflow, _ = load_spec(spec)
    workflow = workflow.model_copy(
        update={"tasks": [workflow.tasks[0].model_copy(update={"retry": cw.Retry(max_attempts=2)})]}
    )
    monkeypatch.setattr(local, "_launch", lambda *_: None)
    directory = tmp_path / "run"
    cw.conduct(workflow, directory=directory)
    first = cw.inspect_run(directory)["steps"]["study/solve"]["attempt"]
    assert frozen_commands(directory) == [["printf %s first > answer"]]

    monkeypatch.setenv("CW_ATTEMPT_MESSAGE", "second")
    receipt = directory / "attempts" / first / "exit"
    receipt.parent.mkdir(parents=True, exist_ok=True)
    receipt.write_text("17")
    db = Store(directory)
    local.mediate(db, first)
    local.drain(db, 1)
    second = cw.inspect_run(directory)["steps"]["study/solve"]["attempt"]
    assert second != first
    assert frozen_commands(directory) == [
        ["printf %s first > answer"],
        ["printf %s second > answer"],
    ]
    assert frozen_bindings(directory) == [
        {"CW_ATTEMPT_MESSAGE": "first"},
        {"CW_ATTEMPT_MESSAGE": "second"},
    ]
    monkeypatch.setenv("CW_ATTEMPT_MESSAGE", "third")
    assert local.mediate(db, first) == "ignored"
    assert frozen_commands(directory)[-1] == ["printf %s second > answer"]
    assert frozen_bindings(directory)[-1] == {"CW_ATTEMPT_MESSAGE": "second"}


def test_simulated_slurm_script_keeps_submission_host_input(site, tmp_path, monkeypatch):
    spec = definition(tmp_path, scheduler="scheduler: {backend: slurm, wallclock: 120}")
    monkeypatch.setenv("CW_ATTEMPT_MESSAGE", "before submit")
    workflow, _ = load_spec(spec)
    directory = site / "run"
    shared = site / "shared"
    cw.conduct(workflow, directory=directory, shared_directory=shared)
    assert frozen_commands(directory) == [["printf %s 'before submit' > answer"]]
    monkeypatch.setenv("CW_ATTEMPT_MESSAGE", "after submit")
    script = site / "91.script"
    (payload,) = (shared / "attempts").glob("*/payload.sh")
    assert "before submit" in payload.read_text()
    subprocess.run(["bash", str(script)], check=True, timeout=10)
    (site / "history").write_text("91|COMPLETED\n")
    cw.reconcile(directory, apply=True)
    assert (shared / "work/study/solve/answer").read_text() == "before submit"


def test_interrupted_staging_cannot_launch_unfrozen_payload(tmp_path, monkeypatch):
    spec = definition(tmp_path)
    monkeypatch.setenv("CW_ATTEMPT_MESSAGE", "committed")
    workflow, _ = load_spec(spec)
    launched = []
    monkeypatch.setattr(local, "_launch", lambda *args: launched.append(args))
    original_prepare = local.prepare

    def interrupt(address, *args, **kwargs):
        if address == "study/solve":
            raise OSError("injected staging interruption")
        return original_prepare(address, *args, **kwargs)

    monkeypatch.setattr(local, "prepare", interrupt)
    directory = tmp_path / "run"
    assert cw.conduct(workflow, directory=directory).status == "failed"
    assert not launched
    assert frozen_commands(directory) == [["printf %s committed > answer"]]
    assert frozen_bindings(directory) == [{"CW_ATTEMPT_MESSAGE": "committed"}]
    monkeypatch.setenv("CW_ATTEMPT_MESSAGE", "changed")
    cw.reconcile(directory, apply=True)
    assert frozen_commands(directory) == [["printf %s committed > answer"]]


def test_cancellation_between_claim_and_binding_does_not_launch(tmp_path, monkeypatch):
    spec = definition(tmp_path)
    monkeypatch.setenv("CW_ATTEMPT_MESSAGE", "pending")
    workflow, _ = load_spec(spec)
    directory = tmp_path / "run"
    launched = []
    monkeypatch.setattr(local, "_launch", lambda *args: launched.append(args))
    original = local.bind_attempt_commands

    def cancel_before_binding(commands):
        cw.cancel(directory)
        return original(commands)

    monkeypatch.setattr(local, "bind_attempt_commands", cancel_before_binding)
    assert cw.conduct(workflow, directory=directory).status in {"cancelling", "cancelled"}
    assert not launched
    with sqlite3.connect(directory / "run.sqlite") as db:
        assert db.execute(
            "SELECT bound,specification,binding FROM attempts WHERE address='study/solve'"
        ).fetchone() == (0, None, "{}")


def test_nested_python_and_yaml_use_the_same_attempt_template(tmp_path):
    yaml = tmp_path / "workflow.yaml"
    yaml.write_text(
        """
workflow:
  name: study
  tasks:
    - name: group
      mode: parallel
      tasks:
        - name: one
          commands: ['printf %s {{ cfg.message | shquote }} > answer']
          outputs: [{path: answer}]
"""
    )
    python = tmp_path / "definition.py"
    python.write_text(
        """
from common_workflows import Output, Task, Workflow
workflow = Workflow(name="study", tasks=[Workflow(name="group", mode="parallel", tasks=[
    Task(name="one", commands=["printf %s {{ cfg.message | shquote }} > answer"],
         outputs=[Output(path="answer")])
])])
"""
    )
    settings = tmp_path / "settings.yaml"
    settings.write_text("cfg: {message: {$env: CW_ATTEMPT_MESSAGE, bind: attempt}}\n")
    from_yaml, _ = load_spec(yaml, settings)
    from_python, _ = load_spec(settings, python=f"{python}:workflow")
    assert from_python == from_yaml
    assert (
        "{{attempt:CW_ATTEMPT_MESSAGE:shquote}}"
        in (cw.resolve(from_yaml)["study/group/one"].commands[0])
    )


def test_suite_and_parameter_space_preserve_attempt_templates(tmp_path):
    model = tmp_path / "models/alpha/model.yaml"
    model.parent.mkdir(parents=True)
    model.write_text("name: alpha\n")
    cfg = "cfg: {message: {$env: CW_ATTEMPT_MESSAGE, bind: attempt}}\n"
    suite = tmp_path / "suite.yaml"
    suite.write_text(
        cfg
        + """
suite:
  name: cases
  directories: [models]
  workflow:
    name: template
    tasks:
      - name: solve
        commands: ['printf %s {{ cfg.message }} > answer']
"""
    )
    grid = tmp_path / "grid.yaml"
    grid.write_text(
        cfg
        + """
tasks:
  solve:
    commands: ['printf %s {{ cfg.message }} > answer']
parameter_space:
  name: study
  template: solve
  axes: {seed: {values: [1, 2]}}
"""
    )
    for spec, address in ((suite, "cases/alpha/solve"), (grid, "study/case-1")):
        workflow, _ = load_spec(spec)
        assert any(
            "{{attempt:CW_ATTEMPT_MESSAGE}}" in command
            for command in cw.resolve(workflow)[address].commands
        )


@pytest.mark.parametrize(
    ("cfg", "command", "axis", "message"),
    [
        ("{$env: CW_ATTEMPT_MESSAGE, bind: run}", "echo ok", "[1]", "environment value"),
        (
            "{$env: CW_ATTEMPT_MESSAGE, bind: attempt}",
            "{{ cfg.message | upper }}",
            "[1]",
            "unsupported",
        ),
        ("{$env: CW_ATTEMPT_MESSAGE, bind: attempt}", "{{ cfg.message", "[1]", "unclosed"),
        (
            "{$env: CW_ATTEMPT_MESSAGE, bind: attempt}",
            "echo ok",
            '["{{ cfg.message }}"]',
            "attempt-bound",
        ),
    ],
)
def test_malformed_or_structural_attempt_reference_is_rejected(
    tmp_path, cfg, command, axis, message
):
    spec = tmp_path / "invalid.yaml"
    spec.write_text(
        f"cfg: {{message: {cfg}}}\n"
        "tasks:\n"
        f"  solve: {{commands: [{json.dumps(command)}]}}\n"
        f"parameter_space: {{template: solve, axes: {{seed: {{values: {axis}}}}}}}\n"
    )
    with pytest.raises(ValueError, match=message):
        load_spec(spec)


def test_pre_binding_database_remains_readable_and_resumable(tmp_path):
    directory = tmp_path / "old-run"
    workflow = cw.Workflow(
        name="study",
        tasks=[
            cw.Task(name="prepare", commands=["echo ready > marker"]),
            cw.Task(name="finish", commands=["echo complete > marker"]),
        ],
    )
    assert cw.conduct(workflow, directory=directory, stop_after="study/prepare").status == "paused"
    with sqlite3.connect(directory / "run.sqlite") as db:
        db.execute("ALTER TABLE attempts DROP COLUMN bound")
        db.execute("UPDATE alembic_version SET version_num='iterations_5'")
    assert cw.inspect_run(directory)["status"] == "paused"
    assert cw.resume(directory).status == "succeeded"
    assert (directory / "work/study/finish/marker").read_text() == "complete\n"
