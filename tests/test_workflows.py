"""Identical workflow contracts for Bash, simulated Slurm and isolated Slurm."""

import json
from pathlib import Path

import pytest

from common_workflows import (
    Input,
    Output,
    Retry,
    Task,
    Workflow,
    attempts,
    cancel,
    diagnose,
    inspect_run,
    load_spec,
    local,
    reconcile,
    resume,
    retry,
)
from common_workflows.store import Store


def pipeline():
    return Workflow(
        name="study",
        tasks=[
            Task(
                name="prepare",
                commands=["echo 42 > data", "echo prepared >> ran"],
                outputs=[Output(path="data")],
            ),
            Task(
                name="solve",
                commands=["cat input/value > result"],
                inputs=[Input(source="data", producer="study/prepare", destination="input/value")],
                outputs=[Output(path="result", contains="42", min_size=3)],
            ),
        ],
    )


def test_serial_file_handoff(backend):
    steps = backend.run(pipeline())
    assert steps["study/prepare"]["state"] == steps["study/solve"]["state"] == "succeeded"
    assert (backend.work() / "study/solve/result").read_text() == "42\n"


@pytest.mark.parametrize(
    ("rule", "codes", "expected"),
    [
        ("all", (0, 0), "succeeded"),
        ("all", (7, 0), "failed"),
        ("one", (7, 0), "succeeded"),
        ("one", (7, 8), "failed"),
        ("none", (7, 8), "succeeded"),
    ],
    ids=["all-pass", "all-mixed", "one-mixed", "one-fail", "none-fail"],
)
def test_parallel(backend, rule, codes, expected):
    workflow = Workflow(
        name="cases",
        mode="parallel",
        success=rule,
        failure="continue",
        tasks=[Task(name=f"case{i}", commands=[f"exit {code}"]) for i, code in enumerate(codes)],
    )
    steps = backend.run(workflow, expected=expected)
    report = diagnose(backend.root / "run")
    for i, code in enumerate(codes):
        assert report.steps[i + 1].tolerated == (bool(code) and expected == "succeeded")
        row = steps[f"cases/case{i}"]
        assert row["exit_code"] == code
        assert row["state"] == ("failed" if code else "succeeded")


def test_nested_parallel_join(backend):
    samples = Workflow(
        name="samples",
        mode="parallel",
        tasks=[
            Task(name=name, commands=[f"echo {n} > count"], outputs=[Output(path="count")])
            for name, n in [("a", 2), ("b", 3)]
        ],
    )
    total = Task(
        name="total",
        inputs=[
            Input(producer=f"study/samples/{name}", source="count", destination=name)
            for name in ("a", "b")
        ],
        commands=["read -r a < a", "read -r b < b", "echo $((a+b)) > sum"],
        outputs=[Output(path="sum", contains="5")],
    )
    steps = backend.run(Workflow(name="study", tasks=[samples, total]))
    assert steps["study/samples"]["state"] == "succeeded"
    assert (backend.work() / "study/total/sum").read_text() == "5\n"


def test_stop_after_and_resume(backend):
    steps = backend.run(pipeline(), stop_after="study/prepare", expected="paused")
    assert steps["study/solve"]["state"] == "waiting"
    assert not (backend.work() / "study/solve").exists()
    marker = backend.work() / "study/prepare/ran"
    marker.write_text("preserved")
    backend.settle(resume(backend.root / "run").directory)
    assert marker.read_text() == "preserved"
    assert (backend.work() / "study/solve/result").read_text() == "42\n"


def test_start_at_fork(backend):
    backend.run(pipeline())
    prior = backend.root / "run"
    original = inspect_run(prior)
    steps = backend.run(pipeline(), name="fork", prior=prior, start_at="study/solve")
    assert steps["study/prepare"]["reused"] == 1
    assert not (backend.work("fork") / "study/prepare/ran").exists()
    assert (backend.work("fork") / "study/solve/result").read_text() == "42\n"
    assert inspect_run(prior) == original


def test_failed_command_skips_successor(backend):
    wf = pipeline()
    wf.tasks[0].commands.append("exit 7")
    steps = backend.run(wf, expected="failed")
    assert steps["study/prepare"]["exit_code"] == 7
    assert steps["study/solve"]["state"] == "skipped"
    assert not (backend.work() / "study/solve").exists()


def test_copy_link_directory_and_chunked_text(backend, tmp_path):
    src = tmp_path / "source files"
    src.mkdir()
    data = src / "data"
    data.write_bytes(b"x" * 65535 + "✓ done".encode())
    task = Task(
        name="stage",
        inputs=[
            Input(source=src, destination="copy"),
            Input(source=data, destination="nested/link", mode="link"),
        ],
        commands=[
            "test -L nested/link",
            "cmp copy/data nested/link",
            "mkdir out",
            "cat copy/data > out/value",
            "cat nested/link > result",
        ],
        outputs=[
            Output(path="out", kind="directory"),
            Output(path="result", contains="✓ done", fresh=True, min_size=65536),
        ],
    )
    wf = Workflow(name="study", tasks=[task, Task(name="next", commands=["true"])])
    steps = backend.run(wf, stop_after="study/stage", expected="paused")
    root = backend.work() / "study/stage"
    assert (root / "nested/link").resolve() == data.resolve()
    assert (root / "out/value").read_bytes() == data.read_bytes()
    assert json.loads(steps["study/stage"]["outputs"])["out"].startswith("directory:")
    data.write_text("changed")
    assert (root / "copy/data").stat().st_size > 65536
    with pytest.raises(ValueError, match="inputs changed"):
        backend.submit(
            wf,
            name="fork",
            prior=backend.root / "run",
            start_at="study/next",
        )


def test_changed_output_blocks_resume_and_fork(backend):
    backend.run(pipeline(), stop_after="study/prepare", expected="paused")
    (backend.work() / "study/prepare/data").write_text("43\n")
    prior = backend.root / "run"
    with pytest.raises(ValueError, match="outputs changed"):
        resume(prior)
    with pytest.raises(ValueError, match="outputs changed"):
        backend.submit(pipeline(), name="fork", prior=prior, start_at="study/solve")
    assert inspect_run(prior)["status"] == "paused"


@pytest.mark.parametrize(
    ("command", "check", "reason"),
    [
        ("true", {}, "result"),
        ("mkdir result", {}, "expected file"),
        ("echo x > result", {"min_size": 10}, "at least"),
        ("echo x > result", {"contains": "done"}, "missing text"),
        ("touch -t 200001010000 result", {"fresh": True}, "stale"),
        ("ln -s missing result", {}, "symbolic link"),
        ("mkfifo result", {"kind": "any"}, "regular file or directory"),
    ],
    ids=["missing", "wrong-type", "too-small", "missing-text", "stale", "symlink", "fifo"],
)
def test_output_failure_preserves_exit(backend, command, check, reason):
    task = Task(name="write", commands=[command], outputs=[Output(path=Path("result"), **check)])
    steps = backend.run(Workflow(name="study", tasks=[task]), expected="failed")
    row = steps["study/write"]
    assert row["exit_code"] == 0
    assert reason in row["detail"]
    task_report = diagnose(backend.root / "run", step="study/write").steps[0]
    assert task_report.phase == "verification"
    assert task_report.outputs[0].status == "failed"
    assert task_report.receipt == "valid"
    assert task_report.exit_code == 0


def test_missing_input_blocks_launch(backend, tmp_path):
    task = Task(
        name="read", inputs=[Input(source=tmp_path / "absent")], commands=["touch launched"]
    )
    steps = backend.run(Workflow(name="study", tasks=[task]), expected="failed")
    assert "absent" in steps["study/read"]["detail"]
    assert not (backend.work() / "study/read/launched").exists()


def test_recovery_after_interrupted_verification(backend, monkeypatch):
    # Lose the submission host after the exit is recorded, before file checks finish.
    def interrupt(*args):
        raise RuntimeError("verification interrupted")

    with monkeypatch.context() as patch:
        patch.setattr(local, "verify", interrupt)
        with pytest.raises(RuntimeError, match="verification interrupted"):
            backend.run(pipeline())
    directory = backend.root / "run"
    row = inspect_run(directory)["steps"]["study/prepare"]
    assert row["state"] == "checking"
    assert row["exit_code"] == 0
    assert "study/prepare: repeat verification" in reconcile(directory)
    reconcile(directory, apply=True)
    steps = backend.settle(directory)
    assert steps["study/prepare"]["attempt"] == row["attempt"]
    assert (backend.work() / "study/prepare/ran").read_text() == "prepared\n"
    assert (backend.work() / "study/solve/result").read_text() == "42\n"


def test_directory_input_rejects_nested_link(backend, tmp_path):
    source = tmp_path / "source"
    source.mkdir()
    outside = tmp_path / "outside"
    outside.write_text("original")
    (source / "link").symlink_to(outside)
    task = Task(name="stage", inputs=[Input(source=source)], commands=["echo edit > source/link"])
    steps = backend.run(Workflow(name="study", tasks=[task]), expected="failed")
    assert "regular file or directory" in steps["study/stage"]["detail"]
    assert outside.read_text() == "original"


@pytest.mark.parametrize("expected", ["succeeded", "failed"])
def test_yaml_file_contracts(backend, tmp_path, expected):
    source = tmp_path / "samples"
    source.mkdir()
    (source / "b.txt").write_text("finished\n")
    (source / "a.txt").write_text("ready\n")
    (source / "header").write_text("report\n")
    spec = tmp_path / "contracts.yaml"
    spec.write_text(
        f"""
workflow:
  name: run
  tasks:
    - name: collect
      inputs:
        - {{source: samples/header, destination: config/title}}
        - {{source: "samples/*.txt", glob: true, destination: input, permissions: "0640"}}
      commands:
        - cat config/title input/*.txt > result.txt
      outputs:
        - path: result.txt
          min_size: 22
          max_size: 22
          contains: [unavailable, finished]
          contains_rule: {"any" if expected == "succeeded" else "all"}
          tail_bytes: 9
          mtime: {{operator: gt, timestamp_ns: 0}}
    - name: next
      commands: ["true"]
"""
    )
    workflow, _ = load_spec(spec)
    steps = backend.run(workflow, expected=expected)
    directory = backend.work() / "run/collect"
    assert (directory / "result.txt").read_text() == "report\nready\nfinished\n"
    assert (directory / "input/a.txt").stat().st_mode & 0o777 == 0o640
    assert steps["run/collect"]["exit_code"] == 0
    report = diagnose(backend.root / "run").steps[1]
    assert report.outputs[0].matched_text_indices == [1]
    assert report.outputs[0].expected_mtime_ns == 0
    if expected == "failed":
        assert report.outputs[0].reason == "missing_text"
        assert steps["run/next"]["state"] == "skipped"


def test_yaml_inputs_bind_to_composed_occurrences_at_staging(backend, tmp_path):
    spec = tmp_path / "composed.yaml"
    spec.write_text(
        """
tasks:
  collect:
    name: collect
    inputs:
      - source: "source/{step_path}/*.txt"
        source_template: true
        glob: true
      - source: "metadata/{step_address}/header"
        source_template: true
    commands: [cat header sample.txt > report]
    outputs: [{path: report}]
workflows:
  group:
    path: layout
    tasks:
      - {ref: collect, key: "first[1]"}
      - {ref: collect, key: second}
workflow:
  name: run
  path: work-area
  tasks: [group]
"""
    )
    workflow, _ = load_spec(spec)
    assert not (tmp_path / "source").exists()
    for key, contents in [("first[1]", "first result\n"), ("second", "second result\n")]:
        source = tmp_path / "source/work-area/layout" / key
        source.mkdir(parents=True)
        (source / "sample.txt").write_text(contents)
        header = tmp_path / "metadata/run/group" / key
        header.mkdir(parents=True)
        (header / "header").write_text(f"{key}\n")
    backend.run(workflow)
    work = backend.work() / "work-area/layout"
    assert (work / "first[1]/report").read_text() == "first[1]\nfirst result\n"
    assert (work / "second/report").read_text() == "second\nsecond result\n"


def test_manual_retry_two_failed_parallel_siblings(backend):
    # Hold local commands until both workers have started. For Slurm the
    # submission host dispatches both siblings before the first reconciliation.
    def failing(name, peer):
        commands = ["touch started"]
        if backend.name == "local":
            commands.append(
                f"for i in {{1..200}}; do test -e ../{peer}/started && break; sleep 0.05; done"
            )
        return Task(name=name, commands=[*commands, "exit 17"])

    parallel = Workflow(
        name="samples",
        mode="parallel",
        failure="stop",
        tasks=[failing("a", "b"), failing("b", "a")],
    )
    workflow = Workflow(
        name="study",
        tasks=[parallel, Task(name="reduce", commands=["echo once >> launches"])],
    )
    a, b = "study/samples/a", "study/samples/b"
    directory = backend.root / "run"
    initial = backend.run(workflow, expected="failed")
    assert initial[a]["exit_code"] == initial[b]["exit_code"] == 17
    assert initial["study/reduce"]["state"] == "skipped"

    retry(directory, a, override=Retry(commands=["echo first > fixed"]))
    middle = backend.settle(directory, expected="failed")
    assert middle[a]["state"] == "succeeded"
    assert middle[b] == initial[b]
    assert middle["study/reduce"]["state"] == "skipped"
    assert (backend.work() / a / "fixed").read_text() == "first\n"
    assert not (backend.work() / "study/reduce/launches").exists()

    retry(directory, b, override=Retry(commands=["echo second > fixed"]))
    final = backend.settle(directory)
    assert final[a] == middle[a]
    assert (backend.work() / b / "fixed").read_text() == "second\n"
    for address in (a, b):
        assert [r["exit_code"] for r in attempts(directory, address)] == [17, 0]
    assert (backend.work() / "study/reduce/launches").read_text() == "once\n"


def test_cancellation_during_retry_delay_preserves_workspace(backend, monkeypatch):
    directory = backend.root / "run"
    address = "study/solve"
    # Stop at the durable delay instead of racing the real clock.
    original = Store.claim

    def cancel_on_delay(db):
        row = original(db)
        if row is None and inspect_run(directory)["steps"][address]["state"] == "retry":
            cancel(directory)
        return row

    monkeypatch.setattr(Store, "claim", cancel_on_delay)
    solve = Task(
        name="solve",
        commands=["echo original > state", "exit 17"],
        retry=Retry(max_attempts=2, delay=10, commands=["echo fixed > state"]),
    )
    backend.run(Workflow(name="study", tasks=[solve]), jobs=1, expected="cancelled")
    reconcile(directory, apply=True)
    failed, cancelled = attempts(directory, address)
    assert failed["exit_code"] == 17 and cancelled["state"] == "cancelled"
    assert cancelled["exit_code"] is None and cancelled["job_id"] is None
    for attempt in (failed, cancelled):
        report = diagnose(directory, attempt=attempt["attempt"])
        workspace = Path(attempt["workspace"])
        assert report.path(report.steps[0].paths["workspace"]) == workspace
        if attempt is failed:
            assert (workspace / "state").read_text() == "original\n"
        else:
            assert not (workspace / "state").exists()
