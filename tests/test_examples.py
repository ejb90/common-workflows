"""Exercise the published examples through the same CLI as a local user."""

import json
from pathlib import Path

from click.testing import CliRunner

from common_workflows.cli import main

EXAMPLES = Path(__file__).resolve().parents[1] / "examples"
BASE = EXAMPLES / "local.yaml"
OVERRIDE = EXAMPLES / "override.yaml"


def invoke(*args: str | Path) -> str:
    result = CliRunner().invoke(main, [str(arg) for arg in args])
    assert result.exit_code == 0, (result.output, result.exception)
    return result.output


def test_preview_does_not_launch_or_create_run(tmp_path: Path) -> None:
    run = tmp_path / "preview"
    output = invoke("conduct", BASE, OVERRIDE, "--directory", run, "--dry-run")
    preview = json.loads(output)
    script = preview["scripts"]["demo/squares/right"]
    assert "x=4" in script and "x=3" not in script
    assert preview["origins"]["tasks.right.commands"] == str(OVERRIDE)
    assert preview["origins"]["tasks.left.commands"] == str(BASE)
    assert not run.exists()


def test_base_example(tmp_path: Path) -> None:
    run = tmp_path / "local example"
    invoke("conduct", BASE, "--directory", run)
    assert (run / "work/demo/total/answer.txt").read_text() == "13\n"
    report = json.loads(invoke("viz", run, "--json"))
    assert report["status"] == "succeeded"
    assert len(report["steps"]) == 5
    for flag in ([], ["--table"], ["--timeline"]):
        assert "succeeded" in invoke("viz", run, *flag)
    fork = tmp_path / "fork"
    invoke("conduct", BASE, "--prior", run, "--start-at", "demo/total", "--directory", fork)
    assert (fork / "work/demo/total/answer.txt").read_text() == "13\n"


def test_composed_example_pauses_and_resumes(tmp_path: Path) -> None:
    run = tmp_path / "layered"
    invoke("conduct", BASE, OVERRIDE, "--directory", run, "--stop-after", "demo/squares")
    work = run / "work/demo"
    assert json.loads(invoke("viz", run, "--json"))["status"] == "paused"
    assert (work / "squares/right/square.txt").read_text() == "16\n"
    assert not (work / "total").exists()
    invoke("resume", run)
    assert json.loads(invoke("viz", run, "--json"))["status"] == "succeeded"
    assert (work / "total/answer.txt").read_text() == "20\n"


def test_stop_boundary_must_select_whole_parallel_group(tmp_path: Path) -> None:
    run = tmp_path / "partial"
    result = CliRunner().invoke(
        main,
        ["conduct", str(BASE), "--directory", str(run), "--stop-after", "demo/squares/left"],
    )
    assert result.exit_code != 0
    assert "demo/squares" in result.output and "parallel" in result.output
    assert not run.exists()
