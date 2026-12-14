"""Run each documented Python example as a user would from a fresh directory."""

import re
import runpy
import shutil
import subprocess
import sys
import textwrap
from pathlib import Path

import pytest

from common_workflows import load_spec, resolve

ROOT = Path(__file__).resolve().parents[1]


def examples():
    for page in sorted((ROOT / "docs").rglob("*.md")):
        text = page.read_text(encoding="utf-8")
        for block in re.finditer(r"^```python\n(.*?)^```$", text, re.MULTILINE | re.DOTALL):
            line = text.count("\n", 0, block.start()) + 1
            yield pytest.param(block[1], id=f"{page.relative_to(ROOT)}:{line}")


@pytest.mark.parametrize("source", list(examples()))
def test_python_example(source: str, tmp_path: Path) -> None:
    shutil.copytree(ROOT / "examples", tmp_path / "examples")
    script = tmp_path / "example.py"
    script.write_text(source, encoding="utf-8")
    subprocess.run([sys.executable, str(script)], cwd=tmp_path, check=True, timeout=60)


@pytest.mark.parametrize(
    "page",
    [*sorted((ROOT / "docs/examples/cookbook").glob("*.md")), ROOT / "docs/guides/slurm.md"],
    ids=lambda page: page.stem,
)
def test_workflow_tabs(page: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Execute the Python tab and check its resolved steps against the YAML tab."""
    text = page.read_text(encoding="utf-8")
    assert re.findall(r'^=== "(.+)"$', text, re.MULTILINE) == ["Python", "YAML"]
    python, yaml = text.split('=== "YAML"')

    def extract(tab: str, language: str) -> str:
        [code] = re.findall(rf"^    ```{language}\n(.*?)^    ```$", tab, re.MULTILINE | re.DOTALL)
        return textwrap.dedent(code)

    monkeypatch.chdir(tmp_path)
    script = page.with_suffix(".py").name
    spec = Path(page.with_suffix(".yaml").name)
    Path(script).write_text(extract(python, "python"), encoding="utf-8")
    definition = extract(yaml, "yaml")
    if definition.strip() == '--8<-- "examples/slurm.yaml"':
        spec = ROOT / "examples/slurm.yaml"
    else:
        spec.write_text(definition, encoding="utf-8")
    workflow = runpy.run_path(script, run_name="__main__")["workflow"]
    loaded, _ = load_spec(spec)
    assert resolve(workflow) == resolve(loaded)
