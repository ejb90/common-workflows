"""Structural environment configuration and saved provenance."""

import json
import sqlite3
from pathlib import Path

import pytest
from click.testing import CliRunner

from common_workflows.cli import main
from common_workflows.specification import SpecificationMetadata, load_spec
from common_workflows.store import Store


def write(path: Path, contents: str) -> Path:
    path.write_text(contents, encoding="utf-8")
    return path


def test_explicit_env_value_captured_during_load(tmp_path: Path, monkeypatch) -> None:
    spec = write(
        tmp_path / "workflow.yaml",
        """
cfg:
  label: {$env: CW_TEST_CFG_LABEL}
workflow:
  name: "{{ cfg.label }}"
  tasks: [{name: task, commands: ["echo {{ cfg.label }}"]}]
""",
    )
    monkeypatch.setenv("CW_TEST_CFG_LABEL", "first")
    metadata = SpecificationMetadata()
    first, _ = load_spec(spec, metadata=metadata)
    assert first.name == "first"
    assert first.tasks[0].commands == ["echo first"]
    assert metadata.cfg == {"label": "first"}
    assert metadata.config_references["workflow.name"] == ["cfg.label"]
    assert metadata.config_references["workflow.tasks.0.commands.0"] == ["cfg.label"]
    monkeypatch.setenv("CW_TEST_CFG_LABEL", "second")
    assert first.name == "first"
    assert first.tasks[0].commands == ["echo first"]
    second, _ = load_spec(spec)
    assert second.name == "second"


def test_unset_env_is_rejected_with_cfg_origin(tmp_path: Path, monkeypatch) -> None:
    monkeypatch.delenv("CW_TEST_CFG_UNSET", raising=False)
    spec = write(
        tmp_path / "invalid.yaml",
        """
cfg: {value: {$env: CW_TEST_CFG_UNSET}}
workflow: {tasks: [{name: task, commands: ["echo {{ cfg.value }}"]}]}
""",
    )
    with pytest.raises(ValueError, match="CW_TEST_CFG_UNSET") as exc:
        load_spec(spec)
    assert str(spec) in str(exc.value)


def test_dry_run_and_snapshot_save_cfg_and_references(tmp_path: Path, monkeypatch) -> None:
    spec = write(
        tmp_path / "workflow.yaml",
        """
cfg: {label: {$env: CW_TEST_CFG_LABEL}}
workflow:
  tasks:
    - name: task
      commands: ["printf %s {{ cfg.label | shquote }} > result"]
      outputs: [{path: result}]
""",
    )
    monkeypatch.setenv("CW_TEST_CFG_LABEL", "first value")
    runner = CliRunner()
    preview = runner.invoke(main, ["conduct", str(spec), "--dry-run"])
    assert preview.exit_code == 0, preview.output
    data = json.loads(preview.output)
    assert data["cfg"] == {"label": "first value"}
    assert data["config_references"]["workflow.tasks.0.commands.0"] == ["cfg.label"]
    assert "first value" in data["scripts"]["root/task"]
    run_dir = tmp_path / "run"
    result = runner.invoke(main, ["conduct", str(spec), "--directory", str(run_dir)])
    assert result.exit_code == 0, result.output
    with sqlite3.connect(run_dir / "run.sqlite") as db:
        saved = json.loads(db.execute("SELECT snapshot FROM run").fetchone()[0])
    assert saved["cfg"] == data["cfg"]
    assert saved["config_references"] == data["config_references"]
    assert Store(run_dir).workflow.tasks[0].commands == ["printf %s 'first value' > result"]
    monkeypatch.setenv("CW_TEST_CFG_LABEL", "changed")
    assert Store(run_dir).workflow.tasks[0].commands == ["printf %s 'first value' > result"]


def test_no_cfg_preview_shape_stays_stable(tmp_path: Path) -> None:
    spec = write(
        tmp_path / "plain.yaml",
        'workflow: {tasks: [{name: task, commands: ["echo ready"]}]}\n',
    )
    result = CliRunner().invoke(main, ["conduct", str(spec), "--dry-run"])
    assert result.exit_code == 0, result.output
    preview = json.loads(result.output)
    assert "cfg" not in preview
    assert "config_references" not in preview


def test_metadata_reuse_clears_prior_configuration(tmp_path: Path) -> None:
    configured = write(
        tmp_path / "configured.yaml",
        """
cfg: {value: ready}
workflow: {tasks: [{name: task, commands: ["echo {{ cfg.value }}"]}]}
""",
    )
    plain = write(
        tmp_path / "plain.yaml",
        'workflow: {tasks: [{name: task, commands: ["echo plain"]}]}\n',
    )
    metadata = SpecificationMetadata()
    load_spec(configured, metadata=metadata)
    assert metadata.has_cfg
    assert metadata.cfg == {"value": "ready"}
    assert metadata.config_references

    load_spec(plain, metadata=metadata)
    assert not metadata.has_cfg
    assert metadata.cfg == {}
    assert metadata.config_references == {}


def test_python_base_accepts_explicit_env_cfg(tmp_path: Path, monkeypatch) -> None:
    python = write(
        tmp_path / "definition.py",
        """
from common_workflows import Task, Workflow
workflow = Workflow(name="root", tasks=[Task(name="task", commands=["echo {{ cfg.value }}"])])
""",
    )
    yaml = write(
        tmp_path / "definition.yaml",
        'workflow: {tasks: [{name: task, commands: ["echo {{ cfg.value }}"]}]}\n',
    )
    cfg = write(tmp_path / "cfg.yaml", "cfg: {value: {$env: CW_TEST_CFG_VALUE}}\n")
    monkeypatch.setenv("CW_TEST_CFG_VALUE", "ready")
    actual, _ = load_spec(cfg, python=f"{python}:workflow")
    expected, _ = load_spec(yaml, cfg)
    assert actual == expected
