"""Shared workspaces preserve serial ownership in Bash and simulated Slurm."""

from pathlib import Path

import pytest

import common_workflows as cw

OWNER = "run/group/prepare"
CONSUMER = "run/group/solve"


def pipeline(command="cat grid > answer", *, mode="serial", share=OWNER, **options):
    owner = cw.Task(
        name="prepare",
        path="workspace",
        commands=["echo ready > grid"],
        outputs=[cw.Output(path="grid")],
    )
    consumer = cw.Task(
        name="solve",
        share_with=share,
        commands=[command],
        outputs=[cw.Output(path="answer")],
        **options,
    )
    return cw.Workflow(
        name="run", tasks=[cw.Workflow(name="group", mode=mode, tasks=[owner, consumer])]
    )


def test_shared_nested_directory(backend):
    workflow = pipeline()
    resolved = cw.resolve(workflow)
    assert resolved[OWNER].path == resolved[CONSUMER].path == Path("run/group/workspace")
    rows = backend.run(workflow)
    assert rows[OWNER]["attempt"] != rows[CONSUMER]["attempt"]
    directory = backend.work() / "run/group"
    assert (directory / "workspace/answer").read_text() == "ready\n"
    assert not (directory / "solve").exists()


def test_shared_fork_resume_and_snapshot(tmp_path):
    workflow = pipeline()
    old = cw.conduct(workflow, directory=tmp_path / "old", stop_after=OWNER)
    assert old.status == "paused"
    assert cw.resume(old.directory).status == "succeeded"
    before = cw.inspect_run(old.directory)
    fork = cw.conduct(
        pipeline("tr a-z A-Z < grid > answer"),
        directory=tmp_path / "new",
        prior=old.directory,
        start_at=CONSUMER,
    )
    assert fork.status == "succeeded"
    assert cw.inspect_run(fork.directory)["steps"][OWNER]["reused"]
    result = Path("work/run/group/workspace/answer")
    assert (fork.directory / result).read_text() == "READY\n"
    assert (old.directory / result).read_text() == "ready\n"
    assert cw.inspect_run(old.directory) == before


@pytest.mark.parametrize(
    "options",
    [
        {"mode": "parallel"},
        {"share": "prepare"},
        {"share": "run/prepare"},
        {"share": CONSUMER},
        {"path": "different"},
        {"retry": cw.Retry(max_attempts=2)},
        {"inputs": [cw.Input(source="external", destination="grid")]},
        {"inputs": [cw.Input(source="external", destination="grid/data")]},
    ],
)
def test_unsafe_sharing_rejected_before_launch(tmp_path, options):
    with pytest.raises(ValueError):
        cw.conduct(pipeline(**options), directory=tmp_path / "run")
    assert not (tmp_path / "run").exists()


def test_manual_retry_preserves_shared_workspace(tmp_path):
    run = cw.conduct(pipeline("exit 1"), directory=tmp_path / "old")
    assert run.status == "failed"
    with pytest.raises(ValueError):
        cw.retry(run.directory, CONSUMER)
    assert (run.directory / "work/run/group/workspace/grid").read_text() == "ready\n"


def test_shared_yaml(tmp_path):
    spec = tmp_path / "workflow.yaml"
    spec.write_text("""workflow:
  name: run
  tasks:
    - name: group
      tasks:
        - name: prepare
          path: workspace
          commands: ["echo ready > grid"]
          outputs: [{path: grid}]
        - name: solve
          share_with: run/group/prepare
          commands: ["cat grid > answer"]
          outputs: [{path: answer}]
""")
    loaded, _ = cw.load_spec(spec)
    assert cw.resolve(loaded) == cw.resolve(pipeline())


def test_consumer_cannot_silently_replace_owner_output(tmp_path):
    run = cw.conduct(pipeline("echo changed > grid; echo ok > answer"), directory=tmp_path / "run")
    row = cw.inspect_run(run.directory)["steps"][CONSUMER]
    assert row["state"] == "failed"
    assert row["exit_code"] == 0
    assert "outputs changed" in row["detail"]
