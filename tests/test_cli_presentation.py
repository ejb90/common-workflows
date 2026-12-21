"""Keep Rich Click help and automation output compatible."""

import json
from pathlib import Path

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


def test_machine_output_stays_plain_json(tmp_path):
    runner = CliRunner()
    preview = runner.invoke(main, ["conduct", str(EXAMPLES / "local.yaml"), "--dry-run"])
    assert preview.exit_code == 0, preview.output
    assert "workflow" in json.loads(preview.stdout)
    assert "\x1b[" not in preview.stdout

    directory = tmp_path / "run"
    run = runner.invoke(
        main, ["conduct", str(EXAMPLES / "local.yaml"), "--directory", str(directory)]
    )
    assert run.exit_code == 0, run.output
    for command in (["viz", str(directory), "--json"], ["diagnose", str(directory), "--json"]):
        result = runner.invoke(main, command)
        assert result.exit_code == 0, result.output
        assert json.loads(result.stdout)
        assert "\x1b[" not in result.stdout
    events = runner.invoke(main, ["diagnose", str(directory), "--events"])
    assert events.exit_code == 0, events.output
    assert all(json.loads(line) for line in events.stdout.splitlines())
    assert "\x1b[" not in events.stdout
