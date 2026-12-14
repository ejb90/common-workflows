"""Run the generated Slurm batch wrappers in Bash without a scheduler."""

import json
import subprocess
from pathlib import Path

import pytest

from common_workflows.arrays import group, write_batch
from common_workflows.models import SlurmScheduler, Task, Workflow, resolve


def test_group_by_direct_parent_and_profile_with_site_limit() -> None:
    profile = SlurmScheduler(max_array_size=2)
    other = SlurmScheduler(partition="other")
    disabled = SlurmScheduler(array=False)

    def task(name: str, scheduler: SlurmScheduler | None = None) -> Task:
        return Task(name=name, commands=["true"], scheduler=scheduler)

    root = Workflow(
        name="root",
        mode="parallel",
        scheduler=profile,
        tasks=[
            task("a"),
            task("b", other),
            task("c", SlurmScheduler(max_array_size=2)),
            task("d", other),
            task("e"),
            task("f", disabled),
            task("g", disabled),
            Workflow(name="nested", mode="parallel", tasks=[task("a"), task("b")]),
            Workflow(name="serial", tasks=[task("a"), task("b")]),
        ],
    )
    steps = resolve(root)
    addresses = [a for a, step in steps.items() if isinstance(step, Task)]
    assert group(steps, addresses) == [
        ["root/a", "root/c"],
        ["root/b", "root/d"],
        ["root/e"],
        ["root/f"],
        ["root/g"],
        ["root/nested/a", "root/nested/b"],
        ["root/serial/a"],
        ["root/serial/b"],
    ]
    assert group(steps, ["root/e", "root/c"]) == [["root/e", "root/c"]]
    assert group(steps, []) == []
    with pytest.raises(ValueError, match="Duplicate"):
        group(steps, ["root/e", "root/e"])


def launch(script: Path, index: str | None = None) -> int:
    # Only the compute node's standard tools are available to the wrapper.
    env = {"PATH": "/usr/bin:/bin"}
    if index is not None:
        env["SLURM_ARRAY_TASK_ID"] = index
    return subprocess.run(
        ["bash", str(script)], check=False, env=env, cwd=script.parent, capture_output=True
    ).returncode


def test_batch_index_is_frozen_before_out_of_order_completion(tmp_path: Path) -> None:
    shared = tmp_path / "shared 'files' $HOME"
    first = tmp_path / "work 'a' $(echo x)"
    second = tmp_path / "work b"
    first.mkdir()
    second.mkdir()
    entries = [
        ("group/first", "id-a", first, 'echo "$SLURM_ARRAY_TASK_ID" > output\necho first\n'),
        ("group/second", "id-b", second, "echo second >&2\nexit 19\n"),
    ]
    wrapper = write_batch(shared, "token", entries)
    index = wrapper.parent / "index.json"
    assert wrapper.parent == shared / "batches/token"
    assert json.loads(index.read_text()) == [
        {"index": i, "address": address, "attempt": attempt, "workdir": str(workdir)}
        for i, (address, attempt, workdir, _) in enumerate(entries)
    ]
    assert not index.stat().st_mode & 0o222
    with pytest.raises(FileExistsError):
        write_batch(shared, "token", entries[::-1])
    a = shared / "attempts/id-a"
    b = shared / "attempts/id-b"
    assert launch(wrapper, "1") == 19
    assert (b / "exit").read_text() == "19\n"
    assert (b / "stderr").read_text() == "second\n"
    assert not (a / "exit").exists()
    assert launch(wrapper, "0") == 0
    assert (a / "exit").read_text() == "0\n"
    assert (a / "stdout").read_text() == "first\n"
    assert (first / "output").read_text() == "0\n"
    assert not list(shared.rglob("exit.tmp"))
    assert launch(wrapper, "1") != 0
    assert (b / "exit").read_text() == "19\n"
    assert (b / "stderr").read_text() == "second\n"


@pytest.mark.parametrize("index", [None, "", "2", "-1", "00", "1+0", "*", "$(echo 0)"])
def test_bad_array_index_cannot_launch_any_payload(tmp_path: Path, index: str | None) -> None:
    wrapper = write_batch(
        tmp_path,
        "token",
        [("a", "x", tmp_path, "touch ran"), ("b", "y", tmp_path, "touch ran")],
    )
    assert launch(wrapper, index) != 0
    assert not (tmp_path / "ran").exists()
    assert not list(tmp_path.rglob("exit"))


def test_singleton_runs_without_index(tmp_path: Path) -> None:
    wrapper = write_batch(tmp_path, "token", [("a", "x", tmp_path, "echo ok")])
    assert launch(wrapper, "1") != 0
    assert launch(wrapper) == 0
    assert (tmp_path / "attempts/x/stdout").read_text() == "ok\n"


def test_broken_shell_payload_never_partially_executes(tmp_path: Path) -> None:
    wrapper = write_batch(tmp_path, "token", [("a", "x", tmp_path, "touch ran\nif")])
    status = launch(wrapper)
    assert status != 0
    assert not (tmp_path / "ran").exists()
    assert int((tmp_path / "attempts/x/exit").read_text()) == status


def test_invalid_batch_has_no_side_effects(tmp_path: Path) -> None:
    entry = ("a", "x", tmp_path, "echo ok")
    for entries in (
        [],
        [entry, entry],
        [("a", "../x", tmp_path, "true")],
        [("a", "id", Path("relative"), "true")],
        [("a", "id", tmp_path, "")],
    ):
        with pytest.raises(ValueError):
            write_batch(tmp_path, "token", entries)
    with pytest.raises(ValueError):
        write_batch(tmp_path, "../bad", [entry])
    assert not list(tmp_path.iterdir())
