"""Recoverable local iterator execution and its durable public evidence."""

import hashlib
import json
import re
import runpy
import textwrap
import threading
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import pytest

import common_workflows as cw
from common_workflows import (
    Bisection,
    GoldenSection,
    Input,
    Iterator,
    IteratorInput,
    Observation,
    Output,
    Task,
    Workflow,
)
from common_workflows.local import mediate
from common_workflows.store import Store


def search(
    *,
    max_evaluations=4,
    fail=False,
    strategy=None,
    final_files=None,
    commands=None,
    retry=None,
    scheduler=None,
) -> Iterator:
    command = (
        "python3 -c 'import json; from pathlib import Path; "
        'x=json.loads(Path("candidate.json").read_text())["parameters"]["x"]; '
        'Path("result.txt").write_text(str(x*x)); '
        'Path("metrics.json").write_text(json.dumps({"version":1,"measurements":{"response":x*x}}))\''
    )
    if fail:
        command = "exit 7"
    body = Task(
        name="solve",
        inputs=[IteratorInput(from_iterator="candidate", destination="candidate.json")],
        commands=commands or [command],
        outputs=[Output(path="result.txt"), Output(path="metrics.json")],
        retry=retry,
        scheduler=scheduler,
    )
    return Iterator(
        name="fit",
        body=body,
        observation=Observation(producer="solve", source="metrics.json", measurement="response"),
        strategy=strategy or Bisection(parameter="x", lower=0, upper=4, target=9, atol=1e-6),
        max_evaluations=max_evaluations,
        final_files=final_files or {},
        outputs=[Output(path="solution.json"), *[Output(path=path) for path in final_files or {}]],
    )


def documented_workflow(tmp_path: Path) -> Workflow:
    page = Path(__file__).resolve().parents[1] / "docs/concepts/iteration.md"
    text = page.read_text(encoding="utf-8").split('=== "YAML"', 1)[0]
    [source] = re.findall(r"^    ```python\n(.*?)^    ```$", text, re.MULTILINE | re.DOTALL)
    script = tmp_path / "documented.py"
    script.write_text(textwrap.dedent(source), encoding="utf-8")
    return runpy.run_path(str(script))["workflow"]


def test_documented_mesh_code_analysis_runs_locally(tmp_path: Path):
    workflow = documented_workflow(tmp_path)
    definition = workflow.model_dump(mode="json")
    run = cw.conduct(workflow, directory=tmp_path / "run")
    assert run.status == "succeeded"
    assert workflow.model_dump(mode="json") == definition
    report = cw.inspect_run(run.directory)
    parent = "study/fit"
    assert report["steps"][parent]["state"] == "succeeded"
    rows = report["iterations"]
    assert [(row["parent"], row["evaluation"]) for row in rows] == [
        (parent, i) for i in range(1, 5)
    ]
    assert [row["candidate"]["parameters"]["x"] for row in rows] == [0, 4, 2, 3]
    assert [row["measurements"]["response"] for row in rows] == [0, 16, 4, 9]
    assert [row["decision"] for row in rows] == ["continue"] * 3 + ["converged"]
    assert [row["attempt_count"] for row in rows] == [3] * 4
    assert "upper bound" in rows[0]["summary"]
    assert "[2.0, 4.0]" in rows[2]["summary"]
    assert rows[-1]["selected_evaluation"] == 4
    for index, row in enumerate(rows, 1):
        prefix = f"{parent}/eval-{index:06d}"
        assert row["producer"] == f"{prefix}/analysis"
        assert row["attempt"] == report["steps"][row["producer"]]["attempt"]
        workspace = run.directory / "work" / prefix
        metrics = (workspace / "analysis/metrics.json").read_bytes()
        assert row["sha256"] == hashlib.sha256(metrics).hexdigest()
        candidate = json.loads((workspace / "code/candidate.json").read_text())
        assert candidate == {"version": 1, "parameters": row["candidate"]["parameters"]}
        assert (workspace / "code/response.txt").read_text() == str(
            candidate["parameters"]["x"] ** 2
        )
    solution = json.loads((run.directory / "work" / parent / "solution.json").read_text())
    assert solution["version"] == 1
    assert solution["parent"] == parent
    assert solution["evaluation"] == 4
    assert solution["parameters"] == {"x": 3}
    assert solution["measurements"] == {"response": 9}
    assert solution["producer"] == f"{parent}/eval-000004/analysis"
    assert solution["attempt"] == rows[-1]["attempt"]
    assert mediate(Store(run.directory), rows[0]["attempt"]) == "ignored"
    assert len(cw.inspect_run(run.directory)["iterations"]) == 4


def test_task_body_final_file_comes_from_best_evaluation(tmp_path: Path):
    fit = search(
        strategy=GoldenSection(parameter="x", lower=0, upper=4, atol=0.1),
        max_evaluations=30,
        final_files={"best.txt": Input(producer="solve", source="result.txt")},
    )
    run = cw.conduct(Workflow(name="study", tasks=[fit]), directory=tmp_path / "run")
    assert run.status == "succeeded"
    solution = json.loads((run.directory / "work/study/fit/solution.json").read_text())
    selected = solution["evaluation"]
    source = run.directory / f"work/study/fit/eval-{selected:06d}/result.txt"
    assert (run.directory / "work/study/fit/best.txt").read_bytes() == source.read_bytes()
    assert solution["measurements"]["response"] == min(
        row["measurements"]["response"] for row in cw.inspect_run(run.directory)["iterations"]
    )


def test_failed_body_has_no_measurement_or_successful_solution(tmp_path: Path):
    workflow = Workflow(
        name="study", tasks=[search(fail=True), Task(name="after", commands=["true"])]
    )
    run = cw.conduct(workflow, directory=tmp_path / "run")
    assert run.status == "failed"
    report = cw.inspect_run(run.directory)
    assert report["steps"]["study/fit"]["state"] == "failed"
    assert report["steps"]["study/after"]["state"] == "skipped"
    assert not (run.directory / "work/study/fit/solution.json").exists()
    assert all(row["measurements"] is None for row in report["iterations"])
    [failed] = report["iterations"]
    assert failed["attempt_count"] == 1
    assert failed["summary"].startswith("Failed")
    assert failed["selected_evaluation"] is None


def test_skipped_iterator_does_not_count_reserved_attempts(tmp_path: Path):
    workflow = Workflow(name="study", tasks=[Task(name="setup", commands=["exit 7"]), search()])
    run = cw.conduct(workflow, directory=tmp_path / "run")
    [skipped] = cw.inspect_run(run.directory)["iterations"]
    assert skipped["decision"] == "skipped"
    assert skipped["summary"] == "Skipped"
    assert skipped["attempt_count"] == 0
    assert skipped["measurements"] is skipped["selected_evaluation"] is None


def test_parallel_iterators_have_independent_ordered_journals(tmp_path: Path):
    peer = search().model_copy(update={"name": "peer", "key": "peer"})
    workflow = Workflow(name="study", mode="parallel", tasks=[search(), peer])
    run = cw.conduct(workflow, directory=tmp_path / "run", jobs=2)
    assert run.status == "succeeded"
    rows = cw.inspect_run(run.directory)["iterations"]
    for parent in ("study/fit", "study/peer"):
        own = [row for row in rows if row["parent"] == parent]
        assert [row["evaluation"] for row in own] == [1, 2, 3, 4]
        assert own[-1]["decision"] == "converged"


def test_nested_serial_iterator_releases_successor_once(tmp_path: Path):
    next_task = Task(
        name="after",
        inputs=[Input(producer="study/group/fit", source="solution.json")],
        commands=["cp solution.json copied.json"],
        outputs=[Output(path="copied.json")],
    )
    workflow = Workflow(name="study", tasks=[Workflow(name="group", tasks=[search(), next_task])])
    run = cw.conduct(workflow, directory=tmp_path / "run")
    assert run.status == "succeeded"
    report = cw.inspect_run(run.directory)
    assert report["steps"]["study/group/after"]["state"] == "succeeded"
    assert (run.directory / "work/study/group/after/copied.json").read_bytes() == (
        run.directory / "work/study/group/fit/solution.json"
    ).read_bytes()
    assert len([row for row in report["iterations"] if row["parent"] == "study/group/fit"]) == 4


def test_fork_at_iterator_boundary_restarts_search(tmp_path: Path):
    workflow = Workflow(
        name="study",
        tasks=[
            Task(name="prepare", commands=["echo ready > ready"], outputs=[Output(path="ready")]),
            search(),
        ],
    )
    old = cw.conduct(workflow, directory=tmp_path / "old")
    assert old.status == "succeeded"
    new = cw.conduct(
        workflow,
        directory=tmp_path / "fork",
        prior=old.directory,
        start_at="study/fit",
    )
    assert new.status == "succeeded"
    report = cw.inspect_run(new.directory)
    assert report["steps"]["study/prepare"]["reused"]
    assert not report["steps"]["study/fit"]["reused"]
    assert [row["evaluation"] for row in report["iterations"]] == [1, 2, 3, 4]
    assert (old.directory / "work/study/fit/solution.json").is_file()
    with pytest.raises(ValueError, match=r"[Ii]terator|[Bb]oundary|[Ee]valuation"):
        cw.conduct(
            workflow,
            directory=tmp_path / "bad-fork",
            prior=old.directory,
            start_at="study/fit/eval-000001",
        )
    assert not (tmp_path / "bad-fork").exists()


def test_retry_keeps_one_candidate_and_records_successful_attempt(tmp_path: Path):
    working_body = search().body
    assert isinstance(working_body, Task)
    fit = search(
        max_evaluations=4,
        commands=["exit 7"],
        retry=cw.Retry(max_attempts=2, commands=working_body.commands),
    )
    run = cw.conduct(Workflow(name="study", tasks=[fit]), directory=tmp_path / "run")
    assert run.status == "succeeded"
    address = "study/fit/eval-000001"
    tries = cw.attempts(run.directory, address)
    assert [row["exit_code"] for row in tries] == [7, 0]
    assert json.loads((Path(tries[0]["workspace"]) / "candidate.json").read_text()) == json.loads(
        (Path(tries[1]["workspace"]) / "candidate.json").read_text()
    )
    rows = cw.inspect_run(run.directory)["iterations"]
    assert [row["evaluation"] for row in rows] == [1, 2, 3, 4]
    assert rows[0]["attempt"] == tries[-1]["attempt"]


def test_slurm_iterator_requires_shared_directory(tmp_path: Path):
    directory = tmp_path / "run"
    workflow = Workflow(name="study", tasks=[search(scheduler=cw.SlurmScheduler())])
    with pytest.raises(ValueError, match="shared_directory"):
        cw.conduct(workflow, directory=directory)
    assert not directory.exists()


def test_pause_after_iterator_then_resume(tmp_path: Path):
    workflow = Workflow(
        name="study", tasks=[search(), Task(name="after", commands=["echo once > marker"])]
    )
    paused = cw.conduct(workflow, directory=tmp_path / "run", stop_after="study/fit")
    assert paused.status == "paused"
    assert (paused.directory / "work/study/fit/solution.json").is_file()
    assert not (paused.directory / "work/study/after/marker").exists()
    resumed = cw.resume(paused.directory)
    assert resumed.status == "succeeded"
    assert (resumed.directory / "work/study/after/marker").read_text() == "once\n"
    assert len(cw.inspect_run(resumed.directory)["iterations"]) == 4


def test_fork_after_iterator_revalidates_solution(tmp_path: Path):
    after = Task(
        name="after",
        inputs=[Input(producer="study/fit", source="solution.json")],
        commands=["cp solution.json copy.json"],
        outputs=[Output(path="copy.json")],
    )
    workflow = Workflow(name="study", tasks=[search(), after])
    old = cw.conduct(workflow, directory=tmp_path / "old")
    assert old.status == "succeeded"
    fork = cw.conduct(
        workflow, directory=tmp_path / "fork", prior=old.directory, start_at="study/after"
    )
    assert fork.status == "succeeded"
    assert cw.inspect_run(fork.directory)["steps"]["study/fit"]["reused"]
    assert (fork.directory / "work/study/after/copy.json").read_bytes() == (
        old.directory / "work/study/fit/solution.json"
    ).read_bytes()
    (old.directory / "work/study/fit/solution.json").write_text("changed")
    with pytest.raises(ValueError, match="fit"):
        cw.conduct(
            workflow,
            directory=tmp_path / "invalid-fork",
            prior=old.directory,
            start_at="study/after",
        )
    assert not (tmp_path / "invalid-fork").exists()


def test_interrupted_assessment_reconciles_without_duplicate_candidates(
    tmp_path: Path, monkeypatch
):
    from common_workflows import iteration

    original = iteration.read_measurements
    called = False

    def interrupt_once(*args):
        nonlocal called
        if not called:
            called = True
            raise RuntimeError("interrupted before decision")
        return original(*args)

    monkeypatch.setattr(iteration, "read_measurements", interrupt_once)
    path = tmp_path / "run"
    with pytest.raises(RuntimeError, match="before decision"):
        cw.conduct(Workflow(name="study", tasks=[search()]), directory=path)
    report = cw.inspect_run(path)
    assert report["iterations"][0]["decision"] == "pending"
    [pending] = report["iterations"]
    assert pending["summary"] == "Pending"
    assert pending["attempt_count"] == 1
    assert pending["measurements"] is pending["selected_evaluation"] is None
    with ThreadPoolExecutor(max_workers=2) as pool:
        reports = list(pool.map(lambda _: cw.reconcile(path, apply=True), range(2)))
    assert reports
    report = cw.inspect_run(path)
    assert report["status"] == "succeeded"
    assert [row["evaluation"] for row in report["iterations"]] == [1, 2, 3, 4]
    assert [row["decision"] for row in report["iterations"]] == ["continue"] * 3 + ["converged"]


def test_interrupted_publication_reconciles_committed_decision(tmp_path: Path, monkeypatch):
    from common_workflows import iteration

    original = iteration.publish_solution
    called = False

    def interrupt_once(*args):
        nonlocal called
        if not called:
            called = True
            raise RuntimeError("interrupted after decision")
        return original(*args)

    monkeypatch.setattr(iteration, "publish_solution", interrupt_once)
    path = tmp_path / "run"
    with pytest.raises(RuntimeError, match="after decision"):
        cw.conduct(Workflow(name="study", tasks=[search()]), directory=path)
    report = cw.inspect_run(path)
    assert [row["evaluation"] for row in report["iterations"]] == [1, 2, 3, 4]
    assert report["iterations"][-1]["decision"] == "converged"
    cw.reconcile(path, apply=True)
    report = cw.inspect_run(path)
    assert report["status"] == "succeeded"
    assert len(report["iterations"]) == 4
    assert (path / "work/study/fit/solution.json").is_file()


def test_cancel_during_assessment_does_not_expand(tmp_path: Path, monkeypatch):
    from common_workflows import iteration

    original = iteration.read_measurements
    entered = threading.Event()
    release = threading.Event()

    def pause(*args):
        entered.set()
        assert release.wait(10)
        return original(*args)

    monkeypatch.setattr(iteration, "read_measurements", pause)
    path = tmp_path / "run"
    with ThreadPoolExecutor(max_workers=1) as pool:
        future = pool.submit(cw.conduct, Workflow(name="study", tasks=[search()]), directory=path)
        assert entered.wait(10)
        cw.cancel(path)
        release.set()
        result = future.result(timeout=15)
    assert result.status == "cancelled"
    report = cw.inspect_run(path)
    assert len(report["iterations"]) == 1
    assert report["iterations"][0]["decision"] == "cancelled"
    assert not (path / "work/study/fit/solution.json").exists()
