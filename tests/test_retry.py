"""Attempt history, bounded retries, explicit operator actions and checkpoint reuse."""

import time
from pathlib import Path

import pytest
from click.testing import CliRunner

import common_workflows as cw
from common_workflows.cli import main
from common_workflows.local import mediate
from common_workflows.store import Store

STEP = "run/solve"


def start(tmp_path, *, commands=None, **options):
    task = cw.Task(name="solve", commands=commands or ["exit 17"], **options)
    workflow = cw.Workflow(
        name="run",
        tasks=[task, cw.Task(name="post", commands=["echo once >> count"])],
    )
    return cw.conduct(workflow, directory=tmp_path / "db")


def test_retry_history_workspace_and_stale_receipts(tmp_path):
    run = start(
        tmp_path,
        commands=["echo broken > state", "echo original", "exit 17"],
        outputs=[cw.Output(path="state", contains="fixed")],
        retry=cw.Retry(
            max_attempts=2,
            commands=["test ! -e state", "echo fixed > state"],
            on=cw.RetryOn(exit_codes=[17]),
        ),
    )
    assert run.status == "succeeded"
    first, last = cw.attempts(run.directory, STEP)
    assert (first["number"], first["state"], first["exit_code"]) == (1, "failed", 17)
    assert (last["number"], last["state"], last["exit_code"]) == (2, "succeeded", 0)
    assert first["attempt"] != last["attempt"]
    assert first["commands"][-1] == "exit 17"
    assert last["commands"][-1] == "echo fixed > state"
    saved = run.directory / "attempts" / first["attempt"]
    assert Path(first["workspace"]) == saved / "work"
    assert Path(last["workspace"]) == run.directory / "work" / STEP
    assert (saved / "work/state").read_text() == "broken\n"
    assert (saved / "stdout").read_text() == "original\n"
    assert (Path(last["workspace"]) / "state").read_text() == "fixed\n"
    history = cw.diagnose(run.directory, attempt=first["attempt"])
    failed = next(s for s in history.steps if s.address == STEP)
    assert failed.state == "failed" and failed.exit_code == 17
    assert failed.attempt_id == first["attempt"] and failed.reason == "nonzero_exit"
    assert failed.attempt_number == 1 and failed.paths["workspace"].endswith(
        f"/{first['attempt']}/work"
    )
    assert history.events and all(event.attempt_id == first["attempt"] for event in history.events)
    with pytest.raises(ValueError):
        cw.diagnose(run.directory, attempt=first["attempt"], step="run/post")
    now = cw.diagnose(run.directory, step=STEP)
    current = next(s for s in now.steps if s.address == STEP)
    assert current.attempt_id == last["attempt"] and current.reason is None
    assert current.attempt_number == 2
    assert current.payload_sha256 != failed.payload_sha256
    assert mediate(Store(run.directory), first["attempt"]) == "ignored"
    cw.reconcile(run.directory, apply=True)
    assert cw.inspect_run(run.directory)["steps"][STEP]["attempt"] == last["attempt"]
    assert (run.directory / "work/run/post/count").read_text() == "once\n"
    output = CliRunner().invoke(
        main, ["viz", str(run.directory), "--attempts"], env={"COLUMNS": "200"}
    )
    assert output.exit_code == 0, output.output
    assert "failed" in output.output and "succeeded" in output.output


@pytest.mark.parametrize("limit,codes,count", [(1, None, 1), (2, [9], 1), (3, None, 3)])
def test_exhaustion_before_failure_propagates(tmp_path, limit, codes, count):
    retry = cw.Retry(max_attempts=limit, on=cw.RetryOn(exit_codes=codes) if codes else None)
    run = start(tmp_path, retry=retry)
    assert run.status == "failed"
    attempts = cw.attempts(run.directory, STEP)
    assert [a["exit_code"] for a in attempts] == [17] * count
    assert len({a["attempt"] for a in attempts}) == count
    assert cw.inspect_run(run.directory)["steps"]["run/post"]["state"] == "skipped"


def test_tolerated_failure_waits_for_retries(tmp_path):
    workflow = cw.Workflow(
        name="run",
        mode="parallel",
        success="one",
        failure="continue",
        max_parallel=1,
        tasks=[
            cw.Task(name="solve", commands=["exit 17"], retry=cw.Retry(max_attempts=2)),
            cw.Task(name="other", commands=["true"]),
        ],
    )
    run = cw.conduct(workflow, directory=tmp_path / "run")
    assert run.status == "succeeded"
    assert len(cw.attempts(run.directory, STEP)) == 2
    assert cw.diagnose(run.directory).steps[1].tolerated
    with pytest.raises(ValueError):
        cw.retry(run.directory, STEP)


@pytest.mark.parametrize("enabled", [False, True])
def test_output_verification_requires_opt_in(tmp_path, enabled):
    run = start(
        tmp_path,
        commands=["echo incomplete > data"],
        outputs=[cw.Output(path="data", contains="done")],
        retry=cw.Retry(
            max_attempts=2,
            on=cw.RetryOn(output_verification=True) if enabled else None,
            commands=["echo done > data"],
        ),
    )
    attempts = cw.attempts(run.directory, STEP)
    assert attempts[0]["exit_code"] == 0 and attempts[0]["state"] == "failed"
    assert len(attempts) == 1 + enabled
    assert run.status == ("succeeded" if enabled else "failed")


def test_staging_failure_never_retries_automatically(tmp_path):
    run = start(
        tmp_path, inputs=[cw.Input(source=tmp_path / "absent")], retry=cw.Retry(max_attempts=3)
    )
    assert run.status == "failed"
    (first,) = cw.attempts(run.directory, STEP)
    assert first["exit_code"] is None


@pytest.mark.parametrize("cmd,expected", [("exit 124", "failed"), ("sleep 30", "succeeded")])
def test_timeout_match_requires_evidence(tmp_path, cmd, expected):
    run = start(
        tmp_path,
        commands=[cmd],
        timeout=cw.PayloadTimeout(duration=1, grace=1),
        retry=cw.Retry(max_attempts=2, on=cw.RetryOn(timeout=True), commands=["true"]),
    )
    assert run.status == expected


def test_delayed_retry(tmp_path):
    before = time.monotonic()
    run = start(tmp_path, retry=cw.Retry(max_attempts=2, delay=1, commands=["true"]))
    assert run.status == "succeeded"
    assert time.monotonic() - before >= 1


def test_manual_cli_attempt_reopens_only_skipped_successors(tmp_path):
    run = start(tmp_path)
    assert run.status == "failed"
    override = tmp_path / "fix.yaml"
    override.write_text('commands: ["echo ok > marker"]\n')
    args = ["retry", str(run.directory), STEP, "--override", str(override)]
    result = CliRunner().invoke(main, args)
    assert result.exit_code == 0, result.output
    assert (run.directory / "work" / STEP / "marker").read_text() == "ok\n"
    assert (run.directory / "work/run/post/count").read_text() == "once\n"
    assert CliRunner().invoke(main, args).exit_code != 0
    assert [a["exit_code"] for a in cw.attempts(run.directory, STEP)] == [17, 0]


def test_manual_attempt_is_single_even_with_budget(tmp_path):
    run = start(tmp_path)
    assert (
        cw.retry(run.directory, STEP, override=cw.Retry(max_attempts=3, commands=["exit 5"])).status
        == "failed"
    )
    assert [a["exit_code"] for a in cw.attempts(run.directory, STEP)] == [17, 5]


def test_retry_specification(tmp_path):
    spec = tmp_path / "retry.yaml"
    spec.write_text("""
workflow:
  name: run
  tasks:
    - name: solve
      commands: ["echo old > dump", "exit 17"]
      checkpoints: {save: {path: dump, contains: old}}
      retry:
        max_attempts: 2
        delay: 0
        on: {exit_codes: [17]}
        commands: ["grep old dump"]
        inputs: [{checkpoint: save, destination: dump}]
        scheduler: {backend: bash, wallclock: 120}
""")
    workflow = cw.Workflow(
        name="run",
        tasks=[
            cw.Task(
                name="solve",
                commands=["echo old > dump", "exit 17"],
                checkpoints={"save": cw.Output(path="dump", contains="old")},
                retry=cw.Retry(
                    max_attempts=2,
                    on=cw.RetryOn(exit_codes=[17]),
                    inputs=[cw.CheckpointInput(checkpoint="save", destination="dump")],
                    commands=["grep old dump"],
                    scheduler=cw.BashScheduler(wallclock=120),
                ),
            )
        ],
    )
    loaded, _ = cw.load_spec(spec)
    assert cw.resolve(loaded) == cw.resolve(workflow)
    assert cw.conduct(loaded, directory=tmp_path / "run").status == "succeeded"


@pytest.mark.parametrize(
    "invalid",
    [
        {"max_attempts": 0},
        {"delay": -1},
        {"checkpoint_policy": "first"},
        {"missing_checkpoint": "ignore"},
        {"inputs": [{"checkpoint": "save", "destination": "../escape"}]},
    ],
)
def test_invalid_retry(invalid):
    with pytest.raises(ValueError):
        cw.Retry(**invalid)


def test_backend_change_forbidden():
    with pytest.raises(ValueError):
        cw.resolve(
            cw.Workflow(
                name="run",
                tasks=[
                    cw.Task(
                        name="solve",
                        commands=["true"],
                        retry=cw.Retry(max_attempts=2, scheduler=cw.SlurmScheduler()),
                    )
                ],
            )
        )


@pytest.mark.parametrize("policy", ["latest_valid", "previous_attempt"])
def test_corrupt_checkpoint_falls_back_only_when_permitted(tmp_path, policy):
    run = start(
        tmp_path,
        commands=["echo first > dump", "exit 17"],
        checkpoints={"save": cw.Output(path="dump", min_size=3)},
    )
    cw.retry(run.directory, STEP, override=cw.Retry(commands=["echo later > dump", "exit 19"]))
    first, second = cw.attempts(run.directory, STEP)
    assert "save" in first["checkpoints"] and "save" in second["checkpoints"]
    original = run.directory / "attempts" / first["attempt"] / "checkpoints/save"
    corrupt = run.directory / "attempts" / second["attempt"] / "checkpoints/save"
    corrupt.write_text("wrong\n")
    attempt = cw.Retry(
        inputs=[cw.CheckpointInput(checkpoint="save", destination="dump")],
        checkpoint_policy=policy,
        commands=["grep first dump", "echo advanced >> dump"],
    )
    final = cw.retry(run.directory, STEP, override=attempt)
    assert original.read_text() == "first\n"
    if policy == "latest_valid":
        assert final.status == "succeeded"
        assert (run.directory / "work" / STEP / "dump").read_text() == "first\nadvanced\n"
    else:
        assert final.status == "failed"
        assert cw.attempts(run.directory, STEP)[-1]["exit_code"] is None


@pytest.mark.parametrize("fallback", ["initial", "fail"])
def test_missing_checkpoint_policy(tmp_path, fallback):
    marker = tmp_path / "marker"
    run = start(
        tmp_path,
        commands=[
            f'if ! test -e "{marker}"; then touch "{marker}"; echo bad > dump; exit 7; fi',
            "echo initial > data",
        ],
        checkpoints={"save": cw.Output(path="dump", contains="good")},
        retry=cw.Retry(
            max_attempts=2,
            missing_checkpoint=fallback,
            commands=["exit 29"],
            inputs=[cw.CheckpointInput(checkpoint="save", destination="restart")],
        ),
    )
    if fallback == "initial":
        assert run.status == "succeeded"
        assert (run.directory / "work" / STEP / "data").read_text() == "initial\n"
    else:
        assert run.status == "failed"
        assert cw.attempts(run.directory, STEP)[-1]["exit_code"] is None


@pytest.mark.parametrize("phase", ["assess", "retry", "after_rename"])
def test_reconcile_interrupted_retry_claim(tmp_path, monkeypatch, phase):
    from common_workflows import local

    original = local._perform

    def interrupt(db, row):
        if row["state"] == phase:
            raise RuntimeError("launcher lost")
        return original(db, row)

    rename = Path.rename

    def interrupt_after_rename(source, target):
        result = rename(source, target)
        if source == tmp_path / "db/work" / STEP:
            raise RuntimeError("launcher lost")
        return result

    with monkeypatch.context() as patch:
        patch.setattr(local, "_perform", interrupt)
        if phase == "after_rename":
            patch.setattr(Path, "rename", interrupt_after_rename)
        with pytest.raises(RuntimeError, match="launcher lost"):
            start(
                tmp_path,
                commands=["echo first > dump", "exit 17"],
                checkpoints={"save": cw.Output(path="dump")},
                retry=cw.Retry(
                    max_attempts=2,
                    inputs=[cw.CheckpointInput(checkpoint="save", destination="dump")],
                    commands=["grep first dump", "echo once >> launched"],
                ),
            )
    directory = tmp_path / "db"
    before = cw.inspect_run(directory)
    assert before["status"] == "running"
    cw.reconcile(directory)
    assert cw.inspect_run(directory) == before
    cw.reconcile(directory, apply=True)
    cw.reconcile(directory, apply=True)
    assert cw.inspect_run(directory)["status"] == "succeeded"
    assert [a["exit_code"] for a in cw.attempts(directory, STEP)] == [17, 0]
    first, _ = cw.attempts(directory, STEP)
    assert (Path(first["workspace"]) / "dump").read_text() == "first\n"
    assert (directory / "work" / STEP / "launched").read_text() == "once\n"


def test_checkpoint_set_cannot_mix_attempts(tmp_path):
    run = start(
        tmp_path,
        commands=["echo one > a", "exit 1"],
        checkpoints={"a": cw.Output(path="a"), "b": cw.Output(path="b")},
    )
    cw.retry(run.directory, STEP, override=cw.Retry(commands=["echo two > b", "exit 1"]))
    request = cw.Retry(
        inputs=[cw.CheckpointInput(checkpoint=name, destination=name) for name in ("a", "b")],
        commands=["echo unsafe > marker"],
    )
    attempt = cw.retry(run.directory, STEP, override=request)
    assert attempt.status == "failed"
    assert not (run.directory / "work" / STEP / "marker").exists()


def test_manual_retry_rejects_completed_downstream_work(tmp_path):
    run = cw.conduct(
        cw.Workflow(
            name="run",
            failure="continue",
            tasks=[
                cw.Task(name="solve", commands=["exit 17"]),
                cw.Task(name="post", commands=["true"]),
            ],
        ),
        directory=tmp_path / "db",
    )
    before = cw.inspect_run(run.directory)
    assert before["steps"]["run/post"]["state"] == "succeeded"
    with pytest.raises(ValueError):
        cw.retry(run.directory, STEP)
    assert cw.inspect_run(run.directory) == before


def test_automatic_retry_replaces_inputs_and_keeps_prerequisites(tmp_path):
    source = tmp_path / "seed"
    source.write_text("initial\n")
    solve = cw.Task(
        name="solve",
        inputs=[cw.Input(source=source)],
        commands=["test -e seed", "exit 17"],
        retry=cw.Retry(
            max_attempts=2,
            inputs=[cw.Input(producer="run/mesh", source="data")],
            commands=["test ! -e seed", "grep mesh data"],
        ),
    )
    mesh = cw.Task(name="mesh", commands=["echo mesh >> data"], outputs=[cw.Output(path="data")])
    run = cw.conduct(cw.Workflow(name="run", tasks=[mesh, solve]), directory=tmp_path / "db")
    assert run.status == "succeeded"
    assert len(cw.attempts(run.directory, "run/mesh")) == 1
    assert len(cw.attempts(run.directory, STEP)) == 2


def test_legacy_attempt_history_and_upgrade(tmp_path):
    """A read must never upgrade an old run, and migration preserves the original ID."""
    from alembic import command
    from alembic.config import Config
    from sqlalchemy import create_engine

    from common_workflows import store

    workflow = cw.Workflow(name="run", tasks=[cw.Task(name="solve", commands=["true"])])
    snapshot = store.snapshot(workflow, {}, cw.resolve(workflow))
    engine = create_engine(f"sqlite:///{tmp_path}/run.sqlite")
    cfg = Config()
    cfg.set_main_option("script_location", str(Path(store.__file__).parent / "migrations"))
    with engine.begin() as c:
        cfg.attributes["connection"] = c
        command.upgrade(cfg, "diagnostics_3")
        c.exec_driver_sql(
            "INSERT INTO run(id,status,snapshot,digest) VALUES('old','paused',?,?)",
            (snapshot, store.digest(snapshot)),
        )
        c.exec_driver_sql("""INSERT INTO steps(address,ordinal,id,attempt,state,inputs)
            VALUES ('run',0,'a','b','active','{}'),('run/solve',1,'c','d','waiting',NULL)""")
    (tmp_path / "work/run").mkdir(parents=True)
    (first,) = cw.attempts(tmp_path, STEP)
    assert first["attempt"] == "d" and first["number"] == 1
    with engine.begin() as c:
        assert (
            c.exec_driver_sql("SELECT version_num FROM alembic_version").scalar_one()
            == "diagnostics_3"
        )
        cfg.attributes["connection"] = c
        command.upgrade(cfg, "head")
        assert c.exec_driver_sql(
            "SELECT attempt, number FROM attempts WHERE address='run/solve'"
        ).one() == ("d", 1)
    engine.dispose()
    assert cw.resume(tmp_path).status == "succeeded"
    (after,) = cw.attempts(tmp_path, STEP)
    assert after["attempt"] == "d" and after["exit_code"] == 0


def test_duplicate_or_unknown_checkpoints_rejected():
    for inputs in [
        [cw.CheckpointInput(checkpoint="missing", destination="seed")],
        [cw.CheckpointInput(checkpoint="known", destination="seed")] * 2,
    ]:
        with pytest.raises(ValueError):
            cw.resolve(
                cw.Workflow(
                    name="run",
                    tasks=[
                        cw.Task(
                            name="solve",
                            commands=["true"],
                            checkpoints={"known": cw.Output(path="dump")},
                            retry=cw.Retry(max_attempts=2, inputs=inputs),
                        )
                    ],
                )
            )


def test_checkpoint_link_not_followed(tmp_path):
    target = tmp_path / "private"
    target.write_text("valid\n")
    run = start(
        tmp_path,
        commands=[f'ln -s "{target}" dump', "exit 17"],
        checkpoints={"save": cw.Output(path="dump")},
        retry=cw.Retry(
            max_attempts=2,
            commands=["echo changed > dump"],
            inputs=[cw.CheckpointInput(checkpoint="save", destination="dump")],
        ),
    )
    assert run.status == "failed"
    first, last = cw.attempts(run.directory, STEP)
    assert first["checkpoints"]["save"]["status"] == "failed"
    assert last["exit_code"] is None
    assert target.read_text() == "valid\n"


def test_pause_resume_and_fork_use_effective_checkpoint_inputs(tmp_path):
    workflow = cw.Workflow(
        name="run",
        tasks=[
            cw.Task(
                name="solve",
                commands=["echo first > dump", "exit 17"],
                checkpoints={"save": cw.Output(path="dump", min_size=1)},
                outputs=[cw.Output(path="dump", contains="new")],
                retry=cw.Retry(
                    max_attempts=2,
                    commands=["echo new >> dump"],
                    inputs=[cw.CheckpointInput(checkpoint="save", destination="dump")],
                ),
            ),
            cw.Task(
                name="post",
                inputs=[cw.Input(producer=STEP, source="dump")],
                commands=["cat dump > result"],
            ),
        ],
    )
    paused = cw.conduct(workflow, directory=tmp_path / "db", stop_after=STEP)
    assert paused.status == "paused"
    before = cw.inspect_run(paused.directory)
    fork = cw.conduct(
        workflow, directory=tmp_path / "fork", prior=paused.directory, start_at="run/post"
    )
    assert cw.inspect_run(paused.directory) == before
    assert cw.inspect_run(fork.directory)["steps"][STEP]["reused"]
    for run in (fork, cw.resume(paused.directory)):
        assert run.status == "succeeded"
        assert (run.directory / "work/run/post/result").read_text() == "first\nnew\n"
    assert len(cw.attempts(paused.directory, STEP)) == 2
