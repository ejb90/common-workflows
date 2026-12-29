"""Interleave recovery and live attempts at the receipt and workspace boundaries."""

from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from threading import Barrier, Event

import pytest

import common_workflows as cw
from common_workflows import batch, local, retries, slurm
from common_workflows.store import Store, now, observe

STEP = "study/solve"


def workflow():
    return cw.Workflow(
        name="study",
        tasks=[
            cw.Task(
                name="solve",
                commands=["echo original > state", "exit 17"],
                retry=cw.Retry(max_attempts=2, commands=["echo fixed > state"]),
            ),
            cw.Task(name="next", commands=["echo once >> count"]),
        ],
    )


@pytest.mark.parametrize("phase", ["archive", "verify"])
def test_recovery_does_not_replay_live_worker(tmp_path, monkeypatch, phase):
    directory = tmp_path / "run"
    entered, release = Event(), Event()
    calls = []
    module = retries if phase == "archive" else local
    original = getattr(module, phase)

    def hold(*args, **kwargs):
        task = args[2] if phase == "archive" else args[0]
        if task.name == "solve":
            calls.append(task.name)
            if len(calls) == 1:
                entered.set()
                assert release.wait(10)
        return original(*args, **kwargs)

    monkeypatch.setattr(module, phase, hold)
    with ThreadPoolExecutor(1) as pool:
        launch = pool.submit(cw.conduct, workflow(), directory=directory)
        try:
            assert entered.wait(10)
            before = cw.inspect_run(directory)
            cw.reconcile(directory, apply=True)
            assert cw.inspect_run(directory) == before
            assert calls == ["solve"]
        finally:
            release.set()
        assert launch.result(timeout=10).status == "succeeded"
    assert (directory / "work/study/next/count").read_text() == "once\n"


@pytest.fixture
def claimed(tmp_path, monkeypatch):
    # Simulate losing the launcher after its submission claim on both attempts.
    monkeypatch.setattr(local, "_launch", lambda *_: None)
    directory = tmp_path / "run"
    cw.conduct(workflow(), directory=directory)
    row = cw.inspect_run(directory)["steps"][STEP]
    assert row["state"] == "submitting"
    return directory, row


def advance_attempt(directory, old):
    receipt = directory / "attempts" / old["attempt"] / "exit"
    receipt.parent.mkdir(parents=True, exist_ok=True)
    receipt.write_text("17")
    db = Store(directory)
    local.mediate(db, old["attempt"])
    local.drain(db, 1)
    current = cw.inspect_run(directory)["steps"][STEP]
    assert current["state"] == old["state"] and current["attempt"] != old["attempt"]
    return current


def test_stale_operator_confirmation_cannot_fail_new_attempt(claimed, monkeypatch):
    directory, old = claimed
    original = batch.read_receipt

    def read_and_replace(root, attempt):
        stale = original(root, attempt)
        advance_attempt(directory, old)
        return stale

    monkeypatch.setattr(batch, "read_receipt", read_and_replace)
    cw.reconcile(directory, apply=True, fail_attempt=old["attempt"])
    current = cw.inspect_run(directory)["steps"][STEP]
    assert current["state"] == "submitting" and current["exit_code"] is None
    assert cw.diagnose(directory, attempt=current["attempt"]).steps[0].observations == {}


def test_stale_observation_is_not_attributed_to_replacement(claimed):
    directory, old = claimed
    advance_attempt(directory, old)
    before = cw.inspect_run(directory)
    with Store(directory).write() as c:
        observe(c, old, "receipt", {"availability": "missing"}, now())
    assert cw.inspect_run(directory) == before


def test_stale_callback_after_receipt_read_is_ignored(claimed, monkeypatch):
    directory, old = claimed
    receipt = directory / "attempts" / old["attempt"] / "exit"
    receipt.parent.mkdir(parents=True, exist_ok=True)
    receipt.write_text("17")
    original = batch.payload_timed_out

    def concurrent_callback(root, attempt, code):
        monkeypatch.setattr(batch, "payload_timed_out", original)
        advance_attempt(directory, old)
        return original(root, attempt, code)

    monkeypatch.setattr(batch, "payload_timed_out", concurrent_callback)
    assert local.mediate(Store(directory), old["attempt"]) == "ignored"
    first, second = cw.attempts(directory, STEP)
    assert first["exit_code"] == 17
    assert second["state"] == "submitting" and second["exit_code"] is None


@pytest.mark.parametrize("stale", [{}, {"91": "FAILED"}])
def test_late_scheduler_response_does_not_change_replacement(site, monkeypatch, stale):
    directory = site / "db"
    job = workflow().model_copy(update={"scheduler": cw.SlurmScheduler()})
    cw.conduct(job, directory=directory, shared_directory=site / "shared")
    original = slurm.inspect_jobs
    after = {}

    def late_response(ids, **kwargs):
        assert ids == ["91"]
        monkeypatch.setattr(slurm, "inspect_jobs", original)
        (site / "history").write_text("91|NODE_FAIL\n")
        cw.reconcile(directory, apply=True)
        after.update(cw.inspect_run(directory))
        assert after["steps"][STEP]["job_id"] == "92"
        return stale

    monkeypatch.setattr(slurm, "inspect_jobs", late_response)
    cw.reconcile(directory, apply=True)
    assert cw.inspect_run(directory) == after
    assert not (site / "93.args").exists()


def test_manual_retry_never_restages_a_skipped_executable(tmp_path, monkeypatch):
    directory = tmp_path / "run"
    source = tmp_path / "input"
    source.write_text("contents")
    jobs = cw.Workflow(
        name="study",
        mode="parallel",
        tasks=[
            cw.Task(name="solve", commands=["exit 17"]),
            cw.Task(name="peer", inputs=[cw.Input(source=source)], commands=["touch ran"]),
        ],
    )
    # Stage both tasks before settling the first failure, as can happen
    # when the foreground worker pool has already admitted the sibling.
    with monkeypatch.context() as patch:
        patch.setattr("common_workflows.api.drain", lambda *_: None)
        cw.conduct(jobs, directory=directory)
    db = Store(directory)
    for _ in range(2):
        local._perform(db, db.claim())
    first = db.claim()
    assert first["address"] == STEP and first["state"] == "executable"
    local._perform(db, db.claim())
    local._perform(db, first)
    before = cw.inspect_run(directory)
    assert before["steps"]["study/peer"]["state"] == "skipped"
    assert (directory / "work/study/peer/input").read_text() == "contents"
    with pytest.raises(ValueError, match="fork"):
        cw.retry(directory, STEP, override=cw.Retry(commands=["true"]))
    assert cw.inspect_run(directory) == before


def test_two_operators_can_grant_only_one_retry(tmp_path, monkeypatch):
    directory = tmp_path / "run"
    task = cw.Task(name="solve", commands=["exit 1"])
    cw.conduct(cw.Workflow(name="study", tasks=[task]), directory=directory)
    ready = Barrier(2)
    select = retries.select

    def select_together(*args):
        candidate = select(*args)
        ready.wait(timeout=10)
        return candidate

    monkeypatch.setattr(retries, "select", select_together)

    def retry_once():
        try:
            return cw.retry(
                directory, STEP, override=cw.Retry(commands=["echo fixed >> count"])
            ).status
        except ValueError as exc:
            assert "changed" in str(exc)
            return "stale"

    with ThreadPoolExecutor(2) as pool:
        futures = [pool.submit(retry_once) for _ in range(2)]
        assert sorted(f.result(timeout=15) for f in futures) == ["stale", "succeeded"]
    assert len(cw.attempts(directory, STEP)) == 2
    assert (directory / "work/study/solve/count").read_text() == "fixed\n"


@pytest.mark.parametrize("size", [1, 2])
def test_operator_cannot_fail_live_slurm_submission(site, monkeypatch, size):
    directory = site / "run"
    submitted, release = Event(), Event()
    original = slurm.submit

    def hold_acknowledgement(*args, **kwargs):
        job = original(*args, **kwargs)
        submitted.set()
        assert release.wait(15)
        return job

    monkeypatch.setattr(slurm, "submit", hold_acknowledgement)
    workflow = cw.Workflow(
        name="samples",
        mode="parallel",
        scheduler=cw.SlurmScheduler(array=True, wallclock=60),
        tasks=[cw.Task(name=f"case{i}", commands=["true"]) for i in range(size)],
    )
    with ThreadPoolExecutor(1) as pool:
        launch = pool.submit(
            cw.conduct, workflow, directory=directory, shared_directory=site / "shared"
        )
        try:
            assert submitted.wait(15)
            target = f"samples/case{size - 1}"
            claim = cw.inspect_run(directory)["steps"][target]
            assert claim["state"] == "submitting"
            with pytest.raises(ValueError, match="Submission active"):
                cw.reconcile(directory, apply=True, adopt_batch=claim["batch_token"], job_id="91")
            cw.reconcile(directory, apply=True, fail_attempt=claim["attempt"])
            assert cw.inspect_run(directory)["steps"][target] == claim
        finally:
            release.set()
        assert launch.result(timeout=15).status == "running"
    rows = cw.inspect_run(directory)["steps"]
    for i in range(size):
        row = rows[f"samples/case{i}"]
        assert row["state"] == "submitted"
        assert row["job_id"] == ("91" if size == 1 else f"91_{i}")
    assert (site / "91.args").exists() and not (site / "92.args").exists()


def test_cancel_after_retry_claim_does_not_start_replacement(tmp_path, monkeypatch):
    directory = tmp_path / "run"
    archive = retries.archive

    def cancel_before_move(db, row, task):
        assert cw.cancel(directory).status == "cancelling"
        archive(db, row, task)

    monkeypatch.setattr(retries, "archive", cancel_before_move)
    assert cw.conduct(workflow(), directory=directory).status == "cancelled"
    cw.reconcile(directory, apply=True)
    failed, cancelled = cw.attempts(directory, STEP)
    assert (Path(failed["workspace"]) / "state").read_text() == "original\n"
    assert cancelled["state"] == "cancelled" and cancelled["exit_code"] is None
    assert not (Path(cancelled["workspace"]) / "state").exists()
    assert not (directory / "work/study/next/count").exists()


def test_operator_cannot_fail_live_local_submission(tmp_path, monkeypatch):
    directory = tmp_path / "run"
    original = local._launch

    def try_to_fail(db, row, step):
        cw.reconcile(directory, apply=True, fail_attempt=row["attempt"])
        assert cw.inspect_run(directory)["steps"][STEP]["state"] == "submitting"
        original(db, row, step)

    monkeypatch.setattr(local, "_launch", try_to_fail)
    task = cw.Task(name="solve", commands=["echo once >> launches"])
    run = cw.conduct(cw.Workflow(name="study", tasks=[task]), directory=directory)
    assert run.status == "succeeded"
    assert (directory / "work/study/solve/launches").read_text() == "once\n"
