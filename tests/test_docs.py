"""Run each documented Python example as a user would from a fresh directory."""

import re
import runpy
import shutil
import subprocess
import sys
import textwrap
from pathlib import Path

import pytest
from yaml import safe_load

from common_workflows import load_spec, resolve

ROOT = Path(__file__).resolve().parents[1]
COOKBOOK = ROOT / "docs/examples/cookbook"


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


def test_cookbook_navigation() -> None:
    nav = safe_load((ROOT / "mkdocs.yml").read_text(encoding="utf-8"))["nav"]
    [section] = [item["Examples"] for item in nav if "Examples" in item]

    def pages(entries):
        for entry in entries:
            if isinstance(entry, dict):
                yield from pages(entry.values())
            elif isinstance(entry, list):
                yield from pages(entry)
            else:
                yield ROOT / "docs" / entry

    assert set(COOKBOOK.rglob("*.md")) <= set(pages(section))


@pytest.mark.parametrize(
    "page",
    [*sorted(COOKBOOK.rglob("*.md")), ROOT / "docs/guides/slurm.md"],
    ids=lambda page: page.relative_to(ROOT / "docs").as_posix(),
)
def test_workflow_tabs(page: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Execute both examples when the YAML tab has a Python driver."""
    text = page.read_text(encoding="utf-8")
    assert re.findall(r'^=== "(.+)"$', text, re.MULTILINE) == ["Python", "YAML"]
    python, yaml = text.split('=== "YAML"')

    def extract(tab: str, language: str) -> str:
        [code] = re.findall(rf"^    ```{language}\n(.*?)^    ```$", tab, re.MULTILINE | re.DOTALL)
        return textwrap.dedent(code)

    monkeypatch.chdir(tmp_path)
    shutil.copytree(ROOT / "examples", tmp_path / "examples")
    script = page.with_suffix(".py").name
    spec = Path(page.with_suffix(".yaml").name)
    Path(script).write_text(extract(python, "python"), encoding="utf-8")
    definition = extract(yaml, "yaml")
    if definition.strip() == '--8<-- "examples/slurm.yaml"':
        spec = ROOT / "examples/slurm.yaml"
    else:
        spec.write_text(definition, encoding="utf-8")
    workflow = runpy.run_path(script, run_name="__main__")["workflow"]
    if page.is_relative_to(COOKBOOK / "suites"):
        driver = Path(f"{page.stem}_driver.py")
        driver.write_text(extract(yaml, "python"), encoding="utf-8")
        loaded = runpy.run_path(str(driver), run_name="__main__")["workflow"]
    else:
        loaded, _ = load_spec(spec)
    assert resolve(workflow) == resolve(loaded)
