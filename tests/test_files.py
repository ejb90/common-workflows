import os
from pathlib import Path

import pytest

from common_workflows.files import check_inputs, copy_reused, stage, verify
from common_workflows.models import Input, Output, Task, Workflow, resolve


def task(**kwargs) -> Task:
    return Task(name="solve", path=Path("solve"), commands=["true"], **kwargs)


def test_inputs_and_changed_source(tmp_path: Path) -> None:
    original = tmp_path / "data"
    original.mkdir()
    (original / "value").write_text("one")
    workspace = tmp_path / "run"
    steps = {
        "solve": task(
            inputs=[
                Input(source=original),
                Input(source=original / "value", destination=Path("nested/input"), mode="link"),
            ]
        )
    }
    before = check_inputs("solve", steps, workspace)
    assert not workspace.exists()
    assert stage("solve", steps, workspace) == before
    linked = workspace / "solve/nested/input"
    assert linked.is_symlink() and linked.read_text() == "one"
    (original / "value").write_text("two")
    assert (workspace / "solve/data/value").read_text() == "one"
    after = check_inputs("solve", steps, workspace)
    assert before["data"] != after["data"]
    assert before["nested/input"] != after["nested/input"]


def test_reuse_producer_output(tmp_path: Path) -> None:
    old, new = tmp_path / "old", tmp_path / "new"
    steps = resolve(
        Workflow(
            name="root",
            tasks=[
                Task(name="mesh", commands=["true"], outputs=[Output(path=Path("grid"))]),
                task(inputs=[Input(producer="root/mesh", source=Path("grid"))]),
            ],
        )
    )
    mesh = steps["root/mesh"]
    stage("root/mesh", steps, old)
    original = old / mesh.path / "grid"
    original.write_bytes(b"mesh")
    evidence = verify(mesh, old, 0)
    copy_reused(mesh, old, new)
    assert verify(mesh, new, 0) == evidence
    stage("root/solve", steps, new)
    assert (new / steps["root/solve"].path / "grid").read_bytes() == b"mesh"
    (new / mesh.path / "grid").write_bytes(b"edit")
    assert original.read_bytes() == b"mesh"
    with pytest.raises(ValueError, match="Conflicting"):
        copy_reused(mesh, old, new)


def test_checks_and_directory_evidence(tmp_path: Path) -> None:
    directory = tmp_path / "solve/dataset"
    directory.mkdir(parents=True)
    result = directory.parent / "result"
    result.write_bytes(b"x" * 65535 + "✓ done".encode())
    step = task(
        outputs=[
            Output(path=Path("dataset"), kind="directory"),
            Output(path=Path("result"), contains="✓ done", min_size=1, fresh=True),
        ]
    )
    baseline = result.stat().st_mtime_ns
    before = verify(step, tmp_path, baseline)
    with pytest.raises(ValueError, match="stale"):
        verify(step, tmp_path, baseline + 1)
    (directory / "more").write_text("more")
    assert before["dataset"] != verify(step, tmp_path, baseline)["dataset"]


@pytest.mark.parametrize(
    ("output", "expected"),
    [
        (Output(path=Path("result"), kind="directory"), "directory"),
        (Output(path=Path("result"), contains="done"), "missing text"),
        (Output(path=Path("result"), min_size=10), "at least 10 bytes"),
    ],
)
def test_output_errors(tmp_path: Path, output: Output, expected: str) -> None:
    (tmp_path / "solve").mkdir()
    (tmp_path / "solve/result").write_text("bad")
    with pytest.raises(ValueError, match=expected):
        verify(task(outputs=[output]), tmp_path, 0)


def test_reject_symlinks_and_devices(tmp_path: Path) -> None:
    outside = tmp_path / "outside"
    outside.mkdir()
    source = tmp_path / "data"
    source.write_text("example")
    workspace = tmp_path / "run"
    workspace.mkdir()
    (workspace / "solve").symlink_to(outside)
    with pytest.raises(ValueError, match="symbolic link"):
        stage("solve", {"solve": task(inputs=[Input(source=source)])}, workspace)
    assert not (outside / "data").exists()
    (outside / "link").symlink_to(source)
    with pytest.raises(ValueError, match="regular file or directory"):
        stage("solve", {"solve": task(inputs=[Input(source=outside)])}, tmp_path)
    os.mkfifo(tmp_path / "solve/pipe")
    with pytest.raises(ValueError, match="regular file or directory"):
        verify(task(outputs=[Output(path=Path("pipe"), kind="any")]), tmp_path, 0)


def test_missing_and_linked_outputs(tmp_path: Path) -> None:
    step = task(outputs=[Output(path=Path("result"))])
    (tmp_path / "solve").mkdir()
    with pytest.raises(FileNotFoundError, match="result"):
        verify(step, tmp_path, 0)
    (tmp_path / "solve/result").symlink_to(tmp_path / "missing")
    with pytest.raises(ValueError, match="symbolic link"):
        verify(step, tmp_path, 0)
