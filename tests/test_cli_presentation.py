"""Keep Rich Click help and automation output compatible."""

import json
import re
from pathlib import Path

from click import unstyle
from click.testing import CliRunner
from rich_click import RichGroup

from common_workflows.cli import main

EXAMPLES = Path(__file__).resolve().parents[1] / "examples"


def test_every_command_uses_rich_click_help():
    assert isinstance(main, RichGroup)
    runner = CliRunner()
    commands = list(main.commands)
    for args in ([], *([name] for name in commands)):
        result = runner.invoke(main, [*args, "--help"])
        assert result.exit_code == 0, (args, result.output)
        assert "╭" in result.output, (args, result.output)
        assert "--help" in result.output


def test_conduct_help_explains_every_input():
    result = CliRunner().invoke(main, ["conduct", "--help"], env={"COLUMNS": "160"})
    assert result.exit_code == 0, result.output
    assert "YAML_FILE" in result.output
    assert "INTEGER RANGE" not in next(
        line for line in result.output.splitlines() if "--verbose" in line
    )
    descriptions = {
        "YAML_FILES": "YAML layers in order.",
        "--prior": "Previous run directory to fork from",
        "--start-at": "Full step address where a fork begins",
        "--stop-after": "Full step address after which the new run pauses",
        "--jobs": "Maximum concurrent local actions",
    }
    for name, description in descriptions.items():
        line = next(
            line for line in unstyle(result.output).splitlines() if line.startswith(f"│ {name} ")
        )
        assert description in line, (name, line)


def test_machine_output_stays_plain_json(tmp_path):
    runner = CliRunner()
    color = {"FORCE_COLOR": "1", "NO_COLOR": ""}
    preview = runner.invoke(main, ["conduct", str(EXAMPLES / "local.yaml"), "--dry-run"], env=color)
    assert preview.exit_code == 0, preview.output
    assert "workflow" in json.loads(preview.stdout)
    assert "\x1b[" not in preview.stdout

    directory = tmp_path / ("long directory " * 5) / "run"
    run = runner.invoke(
        main,
        ["conduct", str(EXAMPLES / "local.yaml"), "--directory", str(directory)],
        env={**color, "COLUMNS": "50"},
    )
    assert run.exit_code == 0, run.output
    assert "\x1b[" in run.stdout
    plain = re.sub(r"\x1b\[[0-9;]*m", "", run.stdout)
    assert str(directory) in plain.replace("\n", "")
    for command in (["viz", str(directory), "--json"], ["diagnose", str(directory), "--json"]):
        result = runner.invoke(main, command, env=color)
        assert result.exit_code == 0, result.output
        assert json.loads(result.stdout)
        assert "\x1b[" not in result.stdout
    events = runner.invoke(main, ["diagnose", str(directory), "--events"], env=color)
    assert events.exit_code == 0, events.output
    assert all(json.loads(line) for line in events.stdout.splitlines())
    assert "\x1b[" not in events.stdout


def test_no_color_keeps_human_status_plain(tmp_path):
    result = CliRunner().invoke(
        main,
        ["conduct", str(EXAMPLES / "local.yaml"), "--directory", str(tmp_path / "run")],
        env={"NO_COLOR": "1"},
    )
    assert result.exit_code == 0, result.output
    assert "succeeded" in result.stdout
    assert "\x1b[" not in result.stdout


def test_coloured_usage_error_keeps_readable_message():
    result = CliRunner().invoke(
        main,
        ["conduct", str(EXAMPLES / "local.yaml"), "--compact"],
        color=True,
        env={"FORCE_COLOR": "1", "NO_COLOR": None},
    )
    assert result.exit_code != 0
    assert "\x1b[" in result.output
    assert "╭─ Error" in unstyle(result.output)
    assert "--compact requires --dry-run" in unstyle(result.output)
