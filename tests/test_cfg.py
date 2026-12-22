"""Layered configuration and restricted specification interpolation."""

import subprocess
from pathlib import Path

import pytest

from common_workflows import resolve
from common_workflows.specification import load_spec


def write(path: Path, contents: str) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(contents, encoding="utf-8")
    return path


def test_cfg_layers_before_and_after_workflow(tmp_path: Path) -> None:
    first = write(
        tmp_path / "settings" / "first.yaml",
        "cfg: {job: {name: first, count: 2}, option: old}\n",
    )
    workflow = write(
        tmp_path / "workflow.yaml",
        """
workflow:
  name: "{{ cfg.job.name }}"
  max_parallel: "{{ cfg.job.count }}"
  tasks:
    - name: task
      commands: ["echo {{ cfg.job.name }} > result"]
      outputs: [{path: result}]
""",
    )
    last = write(
        tmp_path / "settings" / "last.yaml",
        "cfg: {job: {name: final, count: 3}, option: {$remove: true}}\n",
    )
    actual, origins = load_spec(first, workflow, last)
    assert actual.name == "final"
    assert actual.max_parallel == 3
    assert resolve(actual)["final/task"].commands == ["echo final > result"]
    assert origins["cfg.job.name"] == str(last)
    assert origins["cfg.job.count"] == str(last)
    assert "cfg.option" not in origins
    assert origins["workflow.tasks"] == str(workflow)


def test_embedded_reference_quote_and_literal_braces(tmp_path: Path) -> None:
    spec = write(
        tmp_path / "work.yaml",
        """
cfg:
  title: 'a "quote" $dollar'
  count: 4
workflow:
  tasks:
    - name: task
      commands:
        - 'printf %s {{ cfg.title | shquote }} > result'
        - 'echo {{{{ cfg.count }}}} {{ cfg.count }} >> result'
      outputs: [{path: result}]
""",
    )
    actual, _ = load_spec(spec)
    commands = resolve(actual)["root/task"].commands
    assert commands[0] == "printf %s 'a \"quote\" $dollar' > result"
    assert commands[1] == "echo {{ cfg.count }} 4 >> result"


def test_shell_quote_preserves_one_bash_argument(tmp_path: Path) -> None:
    spec = write(
        tmp_path / "quote.yaml",
        """
cfg:
  value: "a 'quote' $dollar\\nnext line"
workflow:
  tasks:
    - name: task
      commands: ['printf %s {{ cfg.value | shquote }} > result']
      outputs: [{path: result}]
""",
    )
    actual, _ = load_spec(spec)
    command = resolve(actual)["root/task"].commands[0]
    subprocess.run(["bash", "-c", command], cwd=tmp_path, check=True)
    assert (tmp_path / "result").read_text() == "a 'quote' $dollar\nnext line"


def test_cfg_references_cfg_and_reports_cycle(tmp_path: Path) -> None:
    valid = write(
        tmp_path / "valid.yaml",
        """
cfg: {base: 7, derived: "{{ cfg.base }}"}
workflow: {tasks: [{name: task, commands: ["echo {{ cfg.derived }}"]}]}
""",
    )
    actual, _ = load_spec(valid)
    assert resolve(actual)["root/task"].commands == ["echo 7"]
    cycle = write(
        tmp_path / "cycle.yaml",
        """
cfg: {first: "{{ cfg.second }}", second: "{{ cfg.first }}"}
workflow: {tasks: [{name: task, commands: ["echo {{ cfg.first }}"]}]}
""",
    )
    with pytest.raises(ValueError, match="cycle"):
        load_spec(cycle)


@pytest.mark.parametrize(
    "expression, message",
    [
        ("cfg.absent", "absent"),
        ("cfg.title.upper()", "unsupported"),
        ("os.environ", "unsupported"),
        ("cfg", "unsupported"),
    ],
)
def test_bad_expression_has_field_and_file(tmp_path: Path, expression: str, message: str) -> None:
    spec = write(
        tmp_path / "invalid.yaml",
        f"""cfg: {{title: hello}}
workflow: {{tasks: [{{name: task, commands: ["echo {{{{ {expression} }}}}"]}}]}}
""",
    )
    with pytest.raises(ValueError, match=message) as exc:
        load_spec(spec)
    assert str(spec) in str(exc.value)
    assert "commands" in str(exc.value)


def test_relative_paths_use_field_declaration(tmp_path: Path) -> None:
    settings = write(tmp_path / "settings" / "values.yaml", "cfg: {source: data.txt}\n")
    workflow = write(
        tmp_path / "flow" / "workflow.yaml",
        """
workflow:
  tasks:
    - name: task
      inputs: [{source: "{{ cfg.source }}"}]
      commands: ["cat data.txt > result"]
      outputs: [{path: result}]
""",
    )
    actual, _ = load_spec(settings, workflow)
    assert resolve(actual)["root/task"].inputs[0].source == tmp_path / "flow" / "data.txt"


def test_absolute_cfg_input_path_stays_absolute(tmp_path: Path) -> None:
    source = tmp_path / "absolute" / "data.txt"
    settings = write(tmp_path / "values.yaml", f'cfg: {{source: "{source}"}}\n')
    workflow = write(
        tmp_path / "flow" / "workflow.yaml",
        """
workflow:
  tasks:
    - name: task
      inputs: [{source: "{{ cfg.source }}"}]
      commands: ["cat data.txt > result"]
      outputs: [{path: result}]
""",
    )
    actual, _ = load_spec(settings, workflow)
    assert resolve(actual)["root/task"].inputs[0].source == source


def test_database_path_uses_declaring_file(tmp_path: Path) -> None:
    settings = write(tmp_path / "settings" / "values.yaml", "cfg: {database: run.db}\n")
    workflow = write(
        tmp_path / "flow" / "workflow.yaml",
        """
workflow:
  database: {path: "{{ cfg.database }}"}
  tasks: [{name: task, commands: ["echo ready"]}]
""",
    )
    actual, _ = load_spec(settings, workflow)
    assert actual.database is not None
    assert actual.database.path == tmp_path / "flow" / "run.db"


def test_suite_directory_uses_declaring_file(tmp_path: Path) -> None:
    models = tmp_path / "flow" / "models"
    write(models / "alpha" / "model.yaml", "name: alpha\n")
    settings = write(tmp_path / "settings" / "values.yaml", "cfg: {models: models}\n")
    suite = write(
        tmp_path / "flow" / "suite.yaml",
        """
suite:
  name: cases
  directories: ["{{ cfg.models }}"]
  workflow: {name: template, tasks: [{name: task, commands: ["echo ready"]}]}
""",
    )
    actual, _ = load_spec(settings, suite)
    assert actual.directories == [models]


def test_python_base_uses_cfg_layer(tmp_path: Path) -> None:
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
    settings = write(tmp_path / "settings.yaml", "cfg: {value: ready}\n")
    expected, _ = load_spec(yaml, settings)
    actual, _ = load_spec(settings, python=f"{python}:workflow")
    assert resolve(actual) == resolve(expected)
