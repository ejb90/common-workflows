from pathlib import Path

import pytest

from common_workflows.models import BashScheduler, Input, Output, Task, Workflow, resolve
from common_workflows.specification import load_spec


def write(path: Path, text: str) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(text, encoding="utf-8")
    return path


def test_overlay_and_python_resolve_identically(tmp_path: Path) -> None:
    base = write(
        tmp_path / "base.yml",
        """
schedulers:
  local: {backend: bash, wallclock: 60}
tasks:
  prep:
    scheduler: local
    commands: ["echo 1", "echo 2"]
    path: old
    inputs: [{source: data}]
    outputs: [{path: result}]
  finish:
    inputs: [{producer: run/group/prep, source: result}]
    commands: [cat result]
workflows:
  group: {tasks: [prep]}
workflow: {name: run, tasks: [group]}
""",
    )
    override = write(
        tmp_path / "subdir" / "override.yml",
        """
schedulers:
  local: {wallclock: 90}
tasks:
  prep:
    path: {$remove: true}
    commands: ["cat data > result"]
workflow: {tasks: [group, finish]}
""",
    )
    actual, origins = load_spec(base, override)
    prep = Task(
        name="prep",
        scheduler=BashScheduler(name="local", wallclock=90),
        commands=["cat data > result"],
        inputs=[Input(source=tmp_path / "data")],
        outputs=[Output(path=Path("result"))],
    )
    finish = Task(
        name="finish",
        commands=["cat result"],
        inputs=[Input(producer="run/group/prep", source=Path("result"))],
    )
    expected = Workflow(name="run", tasks=[Workflow(name="group", tasks=[prep]), finish])
    assert resolve(actual) == resolve(expected)
    assert origins["tasks.prep.commands"] == str(override)
    assert origins["tasks.prep.inputs"] == str(base)
    assert origins["schedulers.local.wallclock"] == str(override)
    assert origins["schedulers.local.backend"] == str(base)
    assert "tasks.prep.path" not in origins


def test_keyed_reuse_and_inline_paths(tmp_path: Path) -> None:
    doc = write(
        tmp_path / "a.yml",
        """
tasks:
  work: {commands: ["echo ok"]}
workflow:
  tasks:
    - {ref: work, key: left}
    - {ref: work, key: right}
    - name: extra
      inputs: [{source: local.txt}]
      commands: [cat local.txt]
""",
    )
    tree = resolve(load_spec(doc)[0])
    assert list(tree) == ["root", "root/left", "root/right", "root/extra"]
    assert tree["root/extra"].inputs[0].source == tmp_path / "local.txt"


@pytest.mark.parametrize(
    "spec, message",
    [
        ("workflow: {tasks: [abc], tasks: [def]}", "duplicate"),
        ("workflow: {tasks: [missing]}", "unknown step"),
        ("workflow: {tasks: []}", "tasks"),
        ("workflow: {tasks: null}", "null"),
        ("workflow: !!python/object/apply:os.system ['date']", "unsupported"),
        ("workflow: &recursive {tasks: [*recursive]}", "limit"),
        (
            "workflow: {tasks: [a]}\ntasks: {a: {scheduler: bad, commands: [ok]}}",
            "unknown scheduler",
        ),
        ("schedulers: {test: {wallclock: 60}}", "backend"),
        ("workflows: {a: {tasks: [b]}, b: {tasks: [a]}}\nworkflow: a", "recursive"),
        ("tasks: {x: {}}\nworkflows: {x: {}}", "ambiguous"),
        (
            "workflow: {tasks: [{name: ok, commands: [ok]}]}\ntasks: {unused: {commands: [ok], typo: 1}}",
            "typo",
        ),
        (
            "workflow: {tasks: [{name: ok, commands: [ok]}]}\nworkflows: {unused: {tasks: [bad]}}",
            "unknown step",
        ),
        ("workflow: {tasks: [{name: ok, commands: [ok]}]}\nbadkey: 1", "unknown sections"),
    ],
)
def test_reject_invalid_specs(tmp_path: Path, spec: str, message: str) -> None:
    with pytest.raises(ValueError, match=message):
        load_spec(write(tmp_path / "bad.yml", spec))


def test_reject_incompatible_override(tmp_path: Path) -> None:
    with pytest.raises(ValueError, match=r"incompatible override at workflow\.tasks"):
        load_spec(
            write(tmp_path / "a.yml", "workflow: {tasks: [one]}"),
            write(tmp_path / "b.yml", "workflow: {tasks: one}"),
        )
