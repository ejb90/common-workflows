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


def test_glob_expansion_and_conflicts(tmp_path: Path) -> None:
    source = tmp_path / "source"
    (source / "nested").mkdir(parents=True)
    (source / "z.txt").write_text("z")
    (source / "nested/a.txt").write_text("a")
    (source / ".hidden.txt").write_text("hidden")
    (tmp_path / "external.txt").write_text("outside")
    (source / "outside").symlink_to(tmp_path, target_is_directory=True)
    workspace = tmp_path / "run"
    item = Input(source=source / "**/*.txt", glob=True, destination="samples")
    steps = {"solve": task(inputs=[item])}
    evidence = check_inputs("solve", steps, workspace)
    assert list(evidence) == ["samples/a.txt", "samples/z.txt"]
    assert stage("solve", steps, workspace) == evidence
    (source / "b.txt").write_text("b")
    assert check_inputs("solve", steps, workspace) != evidence

    (source / "nested/b.txt").write_text("duplicate")
    with pytest.raises(ValueError, match="conflicting destinations"):
        stage("solve", steps, tmp_path / "conflict")
    assert not (tmp_path / "conflict/solve/samples").exists()
    empty = {"solve": task(inputs=[Input(source=source / "*.missing", glob=True)])}
    with pytest.raises(ValueError, match="matched no paths"):
        stage("solve", empty, tmp_path / "empty")


def test_glob_cannot_stage_over_outputs_children_or_links(tmp_path: Path) -> None:
    source = tmp_path / "data"
    source.mkdir()
    (source / "result.txt").write_text("data")
    item = Input(source=source / "*.txt", glob=True)
    steps = {"solve": task(inputs=[item], outputs=[Output(path="result.txt")])}
    with pytest.raises(ValueError, match="conflicting destinations"):
        stage("solve", steps, tmp_path / "output")
    workflow = Workflow(
        name="root", inputs=[item], tasks=[Task(name="result.txt", commands=["true"])]
    )
    with pytest.raises(ValueError, match="conflicting destinations"):
        stage("root", resolve(workflow), tmp_path / "children")
    (source / "link.txt").symlink_to(source / "result.txt")
    with pytest.raises(ValueError, match="regular file or directory"):
        stage("solve", {"solve": task(inputs=[item])}, tmp_path / "links")


def test_copy_metadata_applies_to_top_level_only(tmp_path: Path) -> None:
    source = tmp_path / "data"
    source.mkdir(mode=0o755)
    (source / "value").write_text("value")
    (source / "value").chmod(0o644)
    steps = {
        "solve": task(
            inputs=[
                Input(
                    source=source,
                    destination="renamed",
                    permissions="0700",
                    owner=os.getuid(),
                    group=os.getgid(),
                )
            ]
        )
    }
    stage("solve", steps, tmp_path / "run")
    target = tmp_path / "run/solve/renamed"
    assert target.stat().st_mode & 0o777 == 0o700
    assert (target / "value").stat().st_mode & 0o777 == 0o644
    assert (target.stat().st_uid, target.stat().st_gid) == (os.getuid(), os.getgid())
    assert source.stat().st_mode & 0o777 != 0o700
    with pytest.raises(ValueError, match="copy mode"):
        Input(source=source, mode="link", permissions="0700")


def test_copy_metadata_permission_error_fails_staging(tmp_path: Path, monkeypatch) -> None:
    def deny(*args, **kwargs):
        raise PermissionError("ownership change denied")

    monkeypatch.setattr(os, "chown", deny)
    source = tmp_path / "data"
    source.write_text("value")
    steps = {"solve": task(inputs=[Input(source=source, owner=42)])}
    checks = []
    with pytest.raises(ValueError, match="ownership change denied"):
        stage("solve", steps, tmp_path / "run", checks)
    assert checks[0]["reason"] == "input_metadata_failed"
    assert source.read_text() == "value"


def test_output_long_reverse_search_and_exact_mtime(tmp_path: Path) -> None:
    path = tmp_path / "solve/result"
    path.parent.mkdir()
    text = "✓" + "x" * (2 * 65536) + "✓"
    content = b"prefix" + text.encode() + b"suffix"
    path.write_bytes(content)
    stamp = path.stat().st_mtime_ns
    options = {
        "path": "result",
        "contains": [text, "suffix"],
        "exact_size": len(content),
        "mtime": {"operator": "eq", "timestamp_ns": stamp},
    }
    for reverse in (False, True):
        assert verify(task(outputs=[Output(**options, search_from_end=reverse)]), tmp_path, 0)
    assert verify(task(outputs=[Output(**options, tail_bytes=len(content) - 6)]), tmp_path, 0)
    checks = []
    with pytest.raises(ValueError, match="missing text"):
        verify(task(outputs=[Output(**options, tail_bytes=len(content) - 7)]), tmp_path, 0, checks)
    assert checks[0]["matched_text_indices"] == [1]
    os.utime(path, ns=(stamp, stamp - 1))
    with pytest.raises(ValueError, match="expected mtime eq"):
        verify(task(outputs=[Output(**options)]), tmp_path, 0)


@pytest.mark.parametrize(
    ("options", "reason"),
    [
        ({"max_size": 2}, "output_too_large"),
        ({"exact_size": 4}, "wrong_output_size"),
        ({"contains": ["bad", "missing"], "contains_rule": "all"}, "missing_text"),
        ({"contains": ["other", "missing"], "contains_rule": "any"}, "missing_text"),
    ],
)
def test_expanded_output_failure_evidence(tmp_path: Path, options, reason: str) -> None:
    (tmp_path / "solve").mkdir()
    (tmp_path / "solve/result").write_text("bad")
    checks = []
    with pytest.raises(ValueError):
        verify(task(outputs=[Output(path="result", **options)]), tmp_path, 0, checks)
    assert checks[0]["reason"] == reason
    assert checks[0]["size_bytes"] == 3


@pytest.mark.parametrize(
    "options",
    [
        {"contains": []},
        {"contains": [""]},
        {"tail_bytes": 2},
        {"min_size": 2, "max_size": 1},
        {"exact_size": 1, "max_size": 2},
        {"kind": "directory", "max_size": 2},
    ],
)
def test_reject_invalid_output_rules(options) -> None:
    with pytest.raises(ValueError):
        Output(path="result", **options)
