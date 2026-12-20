import json
from pathlib import Path

import pytest
from click.testing import CliRunner

from common_workflows import Suite, Task, Workflow, slurm
from common_workflows.cli import main
from common_workflows.models import resolve
from common_workflows.specification import load_spec


def write(path: Path, contents: str) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(contents, encoding="utf-8")
    return path


@pytest.fixture
def catalogue(tmp_path: Path) -> Path:
    models = tmp_path / "base" / "models"
    write(models / "alpha" / "model.yaml", "name: alpha\ntag: blue cold\n")
    write(models / "beta" / "model.yaml", "name: beta\ntag: green temperate\n")
    write(models / "gamma" / "model.yaml", "name: gamma\ntag: blue hot\n")
    return models


def test_suite_layers_and_python_equivalence(catalogue: Path, tmp_path: Path) -> None:
    base = write(
        catalogue.parent / "base.yaml",
        """
tasks:
  run: {commands: [echo base]}
workflows:
  template: {tasks: [run]}
suite:
  name: cases
  directories: [models]
  names: [alpha]
  workflow: template
""",
    )
    overlay = write(
        tmp_path / "override" / "filters.yaml",
        """
tasks:
  run: {commands: [echo override]}
suite:
  names: [gamma]
""",
    )
    actual, origins = load_spec(base, overlay)
    expected = Suite(
        name="cases",
        directories=[catalogue],
        names=["gamma"],
        workflow=Workflow(name="template", tasks=[Task(name="run", commands=["echo override"])]),
    )
    assert resolve(actual) == resolve(expected)
    assert origins["suite.directories"] == str(base)
    assert origins["suite.names"] == str(overlay)

    relocated = overlay.parent / "models"
    write(relocated / "different" / "model.yaml", "name: different\n")
    new_root = write(
        overlay.parent / "relocated.yaml",
        "suite: {directories: [models], names: []}",
    )
    assert list(resolve(load_spec(base, new_root)[0])) == [
        "cases",
        "cases/different",
        "cases/different/run",
    ]


def test_inline_suite_in_named_workflow(catalogue: Path) -> None:
    spec = write(
        catalogue.parent / "nested.yaml",
        """
tasks:
  run: {commands: [echo test]}
workflows:
  group:
    tasks:
      - suite:
          name: cases
          directories: [models]
          names: [beta]
          workflow: {name: template, tasks: [run]}
workflow:
  name: root
  tasks: [{ref: group, key: renamed}]
""",
    )
    actual, _ = load_spec(spec)
    expected = Workflow(
        name="root",
        tasks=[
            Workflow(
                name="group",
                key="renamed",
                tasks=[
                    Suite(
                        name="cases",
                        directories=[catalogue],
                        names=["beta"],
                        workflow=Workflow(
                            name="template", tasks=[Task(name="run", commands=["echo test"])]
                        ),
                    )
                ],
            )
        ],
    )
    assert resolve(actual) == resolve(expected)


@pytest.mark.parametrize(
    "contents",
    [
        "tasks: {run: {commands: [echo test]}}",
        "workflow: {tasks: [run]}\nsuite: {directories: [models], workflow: template}",
    ],
)
def test_require_exactly_one_root(tmp_path: Path, contents: str) -> None:
    with pytest.raises(ValueError, match=r"workflow.*suite|suite.*workflow"):
        load_spec(write(tmp_path / "invalid.yaml", contents))


def test_reject_recursive_reference_through_suite(tmp_path: Path) -> None:
    spec = write(
        tmp_path / "recursive.yaml",
        """
workflows:
  template:
    tasks:
      - suite: {name: child, directories: [models], workflow: template}
suite: {name: root, directories: [models], workflow: template}
""",
    )
    with pytest.raises(ValueError, match="recursive"):
        load_spec(spec)


@pytest.mark.parametrize("preview", ["--list-models", "--dry-run"])
def test_cli_filters_replace_yaml_lists_and_preview_without_writes(
    catalogue: Path, tmp_path: Path, preview: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    spec = write(
        catalogue.parent / "preview.yaml",
        """
schedulers:
  batch: {backend: slurm, wallclock: 60}
suite:
  name: cases
  directories: [models]
  names: [alpha]
  keywords: [cold]
  keyword_logic: and
  filter_logic: and
  workflow:
    name: template
    tasks: [{name: execute, scheduler: batch, commands: [echo test]}]
""",
    )

    def unexpected_scheduler_call(*args: object, **kwargs: object) -> None:
        pytest.fail("Preview contacted the scheduler")

    monkeypatch.setattr(slurm, "_run", unexpected_scheduler_call)
    monkeypatch.setattr(slurm, "preflight", unexpected_scheduler_call)
    run_dir = tmp_path / "run"
    database = tmp_path / "database.sqlite"
    shared_dir = tmp_path / "shared"
    before = sorted(tmp_path.rglob("*"))
    result = CliRunner().invoke(
        main,
        [
            "conduct",
            "--spec",
            str(spec),
            preview,
            "--name",
            "beta",
            "--name",
            "unused",
            "--keyword",
            "hot",
            "--keyword",
            "absent",
            "--keyword-logic",
            "or",
            "--filter-logic",
            "or",
            "--directory",
            str(run_dir),
            "--database",
            str(database),
            "--shared-directory",
            str(shared_dir),
        ],
    )
    assert result.exit_code == 0, result.output
    assert sorted(tmp_path.rglob("*")) == before
    payload = json.loads(result.output)
    if preview == "--dry-run":
        assert payload["steps"] == [
            "cases",
            "cases/beta",
            "cases/beta/execute",
            "cases/gamma",
            "cases/gamma/execute",
        ]
        selections = payload["selections"]
    else:
        selections = payload["selections"]
    assert selections["cases"]["count"] == 2
    assert [(model["name"], model["directory"]) for model in selections["cases"]["models"]] == [
        (name, str(catalogue / name)) for name in ("beta", "gamma")
    ]


@pytest.mark.parametrize(
    "options",
    [
        ["--name", "beta"],
        ["--keyword", "hot"],
        ["--keyword-logic", "and"],
        ["--filter-logic", "and"],
        ["--list-models"],
    ],
)
def test_cli_rejects_suite_options_on_ordinary_workflows(
    tmp_path: Path, options: list[str]
) -> None:
    spec = write(
        tmp_path / "ordinary.yaml",
        "workflow: {tasks: [{name: run, commands: [echo test]}]}",
    )
    result = CliRunner().invoke(main, ["conduct", str(spec), *options])
    assert result.exit_code != 0
    assert "suite" in result.output.lower()


def test_cli_executes_nested_suite_with_overridden_selection(
    catalogue: Path, tmp_path: Path
) -> None:
    write(catalogue.parent / "unused-models" / "gamma" / "model.yaml", "name: gamma\n")
    spec = write(
        catalogue.parent / "execute.yaml",
        """
workflows:
  template:
    tasks:
      - name: write
        commands: ['printf "%s" "$CW_MODEL_NAME" > selected.txt']
        outputs: [{path: selected.txt}]
suites:
  cases:
    directories: [models]
    names: [missing]
    workflow: template
  unused:
    directories: [unused-models]
    names: [gamma]
    workflow: template
workflow:
  name: root
  tasks: [{ref: cases, key: renamed}]
""",
    )
    run_dir = tmp_path / "run"
    result = CliRunner().invoke(
        main, ["conduct", "--spec", str(spec), "--name", "beta", "--directory", str(run_dir)]
    )
    assert result.exit_code == 0, result.output
    assert [path.read_text(encoding="utf-8") for path in run_dir.rglob("selected.txt")] == ["beta"]


def test_task_named_database_keeps_relative_work_path(tmp_path: Path) -> None:
    spec = write(
        tmp_path / "task.yaml",
        """
tasks:
  database: {path: workspace, commands: [echo test]}
workflow: {tasks: [database]}
""",
    )
    workflow, _ = load_spec(spec)
    assert resolve(workflow)["root/database"].path == Path("root/workspace")
