"""Exercise presentation options against a saved, nested run."""

import json
from pathlib import Path

import pytest
from click import unstyle
from click.testing import CliRunner

from common_workflows import inspect_run
from common_workflows.cli import main

EXAMPLES = Path(__file__).resolve().parents[1] / "examples"
COLUMNS = "COMMON_WORKFLOWS_VIZ_COLUMNS"
FILTER = "COMMON_WORKFLOWS_VIZ_FILTER"


def invoke(*args, error=False):
    result = CliRunner().invoke(main, list(map(str, args)), env={"COLUMNS": "160"})
    if error:
        assert result.exit_code != 0 and "╭─ Error" in unstyle(result.output), result.output
    else:
        assert result.exit_code == 0, (result.output, result.exception)
    # Preserve raw machine output so ANSI escapes still fail JSON checks.
    return result.output if "--json" in args else unstyle(result.output)


@pytest.fixture(scope="module")
def run(tmp_path_factory):
    directory = tmp_path_factory.mktemp("viz") / "run"
    invoke("conduct", EXAMPLES / "local.yaml", "--directory", directory)
    return directory


@pytest.fixture(autouse=True)
def clean_environment(monkeypatch):
    monkeypatch.delenv(COLUMNS, raising=False)
    monkeypatch.delenv(FILTER, raising=False)


def test_defaults_and_machine_views(run, monkeypatch):
    assert "left  succeeded" in invoke("viz", run)
    table = invoke("viz", run, "--table")
    for heading in ("Address", "State", "Exit", "Attempt", "Slurm job", "Detail"):
        assert heading in table
    timeline = invoke("viz", run, "--timeline")
    monkeypatch.setenv(COLUMNS, "unknown")
    monkeypatch.setenv(FILTER, "bad expression")
    assert json.loads(invoke("viz", run, "--json")) == inspect_run(run)
    assert invoke("viz", run, "--timeline") == timeline
    for view in ("--timeline", "--json"):
        invoke("viz", run, view, "--columns", "name", error=True)
        invoke("viz", run, view, "--filter", "name=left", error=True)


def test_precedence_is_per_option(run, tmp_path, monkeypatch):
    config = tmp_path / "viz.toml"
    config.write_text('[viz]\ncolumns = ["name", "exit"]\nfilter = "name = left"\n')
    args = ["viz", run, "--config", config]
    assert "left  0" in invoke(*args)
    monkeypatch.setenv(FILTER, "name = right")
    assert "right  0" in invoke(*args)
    monkeypatch.setenv(COLUMNS, "exit, name")
    assert "0  right" in invoke(*args)
    assert "0  total" in invoke(*args, "--filter", "name=total")
    assert "succeeded  right" in invoke(*args, "--columns", "state,name")


def test_hidden_column_filter_and_ancestry(run):
    args = ["viz", run, "--columns", "exit,name", "--filter", 'address = "demo/squares/left"']
    tree = invoke(*args)
    assert tree.index("demo") < tree.index("squares") < tree.index("0  left")
    assert "right" not in tree and "total" not in tree
    table = invoke(*args, "--table")
    assert table.index("Exit") < table.index("Name")
    assert "left" in table
    assert all(word not in table for word in ("demo", "squares", "right", "total", "Address"))


@pytest.mark.parametrize(
    ("expression", "matches"),
    [
        ("name = left OR name = right AND name = total", {"left"}),
        ("(name=left or name=right) and not (name=left)", {"right"}),
        ('address CONTAINS "squares/" AND name excludes igh', {"left"}),
        ("name != left AND exit=0", {"right", "total"}),
        ("name = lef OR name contains LEFT", set()),
        ("job_id != 91 OR job_id excludes 1", set()),
        ("NOT job_id = 91 AND exit = 0", {"left", "right", "total"}),
    ],
)
def test_filter_semantics(run, expression, matches):
    table = invoke("viz", run, "--table", "--columns", "name", "--filter", expression)
    names = {"demo", "squares", "left", "right", "total"}
    assert names.intersection(table.split()) == matches


@pytest.mark.parametrize(
    "expression",
    [
        "",
        "unknown=x",
        "name",
        "name =",
        "name > x",
        "name=x AND",
        "(name=x",
        "name=x)",
        'name="unfinished',
        "name=x name=y",
        "OR name=x",
        "name=x OR NOT",
        pytest.param("(" * 275 + "name=x" + ")" * 275, id="excessive-nesting"),
    ],
)
def test_invalid_expression(run, expression):
    invoke("viz", run, "--filter", expression, error=True)


@pytest.mark.parametrize("columns", ["name,typo", "name, name", "exit,,state", ""])
def test_invalid_columns(run, columns, monkeypatch):
    invoke("viz", run, "--columns", columns, error=True)
    monkeypatch.setenv(COLUMNS, columns)
    invoke("viz", run, error=True)


@pytest.mark.parametrize(
    "setting", ['columns = ["name","name"]', 'columns = "name"', "filter = 1", "columns = ["]
)
def test_invalid_config(run, tmp_path, setting):
    config = tmp_path / "broken.toml"
    config.write_text(f"[viz]\n{setting}\n")
    invoke("viz", run, "--config", config, error=True)


def test_compact_preview_is_offline(site):
    run = site / "preview"
    args = ["conduct", EXAMPLES / "local.yaml", "--directory", run, "--compact"]
    assert "--dry-run" in invoke(*args, error=True)
    local = invoke(*args, "--dry-run")
    assert "demo/squares/left" in local and "local" in local.lower()
    slurm = invoke("conduct", EXAMPLES / "slurm.yaml", "--directory", run, "--dry-run", "--compact")
    assert "study/samples/first  Slurm short  array 1[0]" in slurm
    assert "study/total  Slurm short  single job" in slurm
    assert "Slurm array 1 candidate  --array=0-2%2" in slurm
    assert "echo 120" not in slurm and "square.txt" not in local
    assert not run.exists() and not (site / "91.args").exists()


def test_filter_simulated_array_element(site):
    run = site / "run"
    invoke(
        "conduct",
        EXAMPLES / "slurm.yaml",
        "--directory",
        run,
        "--shared-directory",
        site / "shared",
    )
    args = [
        "viz",
        run,
        "--columns",
        "name,job_id,scheduler_state,exit",
        "--filter",
        "scheduler_state = SUBMITTED AND job_id = 91_1",
    ]
    tree = invoke(*args)
    assert "second  91_1  SUBMITTED  —" in tree
    assert "first" not in tree and "third" not in tree
    table = invoke(*args, "--table")
    assert "91_1" in table and "91_0" not in table and "91_2" not in table
