"""Exercise pause and fork boundaries against real local runs."""

from pathlib import Path

import pytest

from common_workflows import Input, Output, Task, Workflow, conduct, inspect_run, resume
from common_workflows.store import Store


def pipeline(source: Path) -> Workflow:
    return Workflow(
        name="root",
        tasks=[
            Task(
                name="prepare",
                inputs=[Input(source=source)],
                commands=["cat data > grid", "echo ran > marker"],
                outputs=[Output(path=Path("grid"), min_size=1)],
            ),
            Task(
                name="solve",
                inputs=[Input(source=Path("grid"), producer="root/prepare")],
                commands=["cat grid > answer"],
                outputs=[Output(path=Path("answer"))],
            ),
        ],
    )


def test_pause_then_resume_uses_saved_specification(tmp_path: Path) -> None:
    source = tmp_path / "data"
    source.write_text("old")
    wf = pipeline(source)
    run = conduct(wf, directory=tmp_path / "run", stop_after="root/prepare")
    assert run.status == "paused"
    root = run.directory / "work/root"
    assert not (root / "solve").exists()
    (root / "prepare/marker").write_text("preserve me")
    wf.tasks.clear()
    finished = resume(run.directory)
    assert finished.status == "succeeded"
    assert (root / "prepare/marker").read_text() == "preserve me"
    assert (root / "solve/answer").read_text() == "old"


def test_fork_reuses_only_prerequisites_and_preserves_history(tmp_path: Path) -> None:
    source = tmp_path / "data"
    source.write_text("first")
    wf = pipeline(source)
    old = conduct(wf, directory=tmp_path / "original")
    assert old.status == "succeeded"
    original = inspect_run(old.directory)
    # A changed successor is allowed, provided none of its prerequisites changed.
    wf.tasks[1].commands.append("echo '-second' >> answer")
    new = conduct(wf, directory=tmp_path / "fork", prior=old.directory, start_at="root/solve")
    assert new.status == "succeeded"
    history = inspect_run(new.directory)
    assert history["prior"] == old.id
    assert history["steps"]["root/prepare"]["reused"]
    assert not history["steps"]["root/solve"]["reused"]
    fork = new.directory / "work/root"
    assert (fork / "solve/answer").read_text() == "first-second\n"
    assert not (fork / "prepare/marker").exists()
    (fork / "prepare/grid").write_text("different")
    assert (old.directory / "work/root/prepare/grid").read_text() == "first"
    assert (old.directory / "work/root/solve/answer").read_text() == "first"
    assert inspect_run(old.directory) == original


@pytest.mark.parametrize("change", ["input", "output", "missing", "definition"])
def test_refuse_invalid_prerequisites(tmp_path: Path, change: str) -> None:
    source = tmp_path / "data"
    source.write_text("first")
    wf = pipeline(source)
    old = conduct(wf, directory=tmp_path / "original", stop_after="root/prepare")
    assert old.status == "paused"
    grid = old.directory / "work/root/prepare/grid"
    if change == "input":
        source.write_text("other")
    elif change == "output":
        grid.write_text("other")
    elif change == "missing":
        grid.unlink()
    else:
        wf.tasks[0].commands.append("echo changed")
    with pytest.raises(ValueError, match="prepare"):
        conduct(wf, directory=tmp_path / "fork", prior=old.directory, start_at="root/solve")
    assert not (tmp_path / "fork/work/root/solve").exists()
    if change != "definition":
        with pytest.raises(ValueError, match="prepare"):
            resume(old.directory)
        assert inspect_run(old.directory)["status"] == "paused"


def test_failed_producer_cannot_be_reused_even_if_an_output_exists(tmp_path: Path) -> None:
    source = tmp_path / "data"
    source.write_text("first")
    wf = pipeline(source)
    wf.tasks[0].commands.append("exit 2")
    old = conduct(wf, directory=tmp_path / "original")
    assert old.status == "failed"
    assert (old.directory / "work/root/prepare/grid").is_file()
    with pytest.raises(ValueError, match="prepare"):
        conduct(wf, directory=tmp_path / "fork", prior=old.directory, start_at="root/solve")


def test_ambiguous_labels_and_partial_parallel_boundaries(tmp_path: Path) -> None:
    wf = Workflow(
        name="root",
        mode="parallel",
        tasks=[
            Task(name="same", key="left", commands=["true"]),
            Task(name="same", key="right", commands=["true"]),
        ],
    )
    for boundary in ("same", "root/same", "root/left"):
        with pytest.raises(ValueError):
            conduct(wf, directory=tmp_path / "run", stop_after=boundary)


def test_pause_after_parallel_subtree(tmp_path: Path) -> None:
    preparation = Workflow(
        name="group",
        mode="parallel",
        tasks=[Task(name=name, commands=["echo ready > done"]) for name in ("one", "two")],
    )
    wf = Workflow(name="root", tasks=[preparation, Task(name="last", commands=["true"])])
    paused = conduct(wf, directory=tmp_path / "run", stop_after="root/group")
    root = paused.directory / "work/root"
    assert paused.status == "paused"
    for child in ("one", "two"):
        assert (root / "group" / child / "done").is_file()
    assert not (root / "last").exists()
    assert resume(paused.directory).status == "succeeded"


def test_corrupt_snapshot_prevents_resume(tmp_path: Path) -> None:
    source = tmp_path / "data"
    source.write_text("original")
    run = conduct(pipeline(source), directory=tmp_path / "run", stop_after="root/prepare")
    assert run.status == "paused"
    db = Store(run.directory)
    with db.write() as connection:
        connection.exec_driver_sql("UPDATE run SET snapshot = '{}'")
    with pytest.raises(ValueError, match="checksum"):
        resume(run.directory)
    assert not (db.workspace / "root/solve").exists()
