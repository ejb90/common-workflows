"""Test scheduler requests and replies without contacting any real cluster."""

import subprocess
from collections.abc import Iterator
from pathlib import Path
from unittest.mock import MagicMock, patch

import pytest

from common_workflows import slurm
from common_workflows.models import SlurmScheduler


@pytest.fixture
def client() -> Iterator[MagicMock]:
    with patch("common_workflows.slurm.subprocess.run", autospec=True) as invoke:
        yield invoke


def reply(out: str = "", error: str = "", code: int = 0) -> subprocess.CompletedProcess[str]:
    return subprocess.CompletedProcess([], code, out, error)


def test_preflight_checks_cli_availability_without_contacting_cluster(client: MagicMock) -> None:
    with (
        patch("common_workflows.slurm.shutil.which", side_effect=["sbatch", None, None, "scancel"]),
        pytest.raises(slurm.SchedulerError, match="squeue, sacct"),
    ):
        slurm.preflight()
    with patch("common_workflows.slurm.shutil.which", return_value="available"):
        slurm.preflight()
    client.assert_not_called()


@pytest.mark.parametrize(
    "count,cap,receipt,expected_array,pattern",
    [
        (1, None, "52\n", None, "%j"),
        (2, None, "52;test-cluster\n", "--array=0-1", "%A_%a"),
        (12, 3, "52\n", "--array=0-11%3", "%A_%a"),
    ],
)
def test_submit_argv(
    client: MagicMock,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    count: int,
    cap: int | None,
    receipt: str,
    expected_array: str | None,
    pattern: str,
) -> None:
    monkeypatch.setenv("SBATCH_ARRAY_INX", "0-99")
    monkeypatch.setenv("SBATCH_WAIT", "1")
    monkeypatch.setenv("SLURM_CONF", "site.conf")
    script = tmp_path / "shared path %j" / "batch;run.sh"
    profile = SlurmScheduler(wallclock=61, array_parallelism=cap)
    client.return_value = reply(receipt)
    assert slurm.submit(profile, script, "cw-test", count) == "52"
    client.assert_called_once()
    args = client.call_args.args[0]
    opts = client.call_args.kwargs
    assert args[0] == "sbatch" and args[-1] == str(script)
    assert {"--parsable", "--no-requeue", "--job-name=cw-test", *profile.sbatch_args()} <= set(args)
    assert f"--chdir={script.parent}" in args
    log_dir = str(script.parent).replace("%", "%%")
    assert f"--output={log_dir}/slurm-{pattern}.out" in args
    assert f"--error={log_dir}/slurm-{pattern}.err" in args
    assert [a for a in args if a.startswith("--array=")] == (
        [expected_array] if expected_array else []
    )
    assert not opts.get("shell") and opts["timeout"] > 0
    assert "SBATCH_ARRAY_INX" not in opts["env"] and "SBATCH_WAIT" not in opts["env"]
    assert opts["env"]["SLURM_CONF"] == "site.conf"


@pytest.mark.parametrize(
    "profile,count",
    [
        (SlurmScheduler(), 0),
        (SlurmScheduler(array=False), 2),
        (SlurmScheduler(max_array_size=2), 3),
    ],
)
def test_reject_invalid_batch_before_dispatch(
    client: MagicMock, profile: SlurmScheduler, count: int
) -> None:
    with pytest.raises(slurm.RejectedError):
        slurm.submit(profile, Path("run.sh"), "token", count)
    client.assert_not_called()


@pytest.mark.parametrize(
    "failure",
    [
        reply(""),
        reply("Submitted batch job 42"),
        reply("42;first;second"),
        reply("42\n43\n"),
        reply("0"),
        reply("42", "Access denied", 1),
        reply("", "Socket timed out on send/recv operation", 1),
        reply("", "Unknown problem", 1),
        reply("", "signal", -9),
        subprocess.TimeoutExpired("sbatch", 30),
        OSError("read error"),
    ],
)
def test_uncertain_dispatch_is_never_retried_or_reported_as_rejected(
    client: MagicMock, failure: object
) -> None:
    client.side_effect = [failure]
    with pytest.raises(slurm.SchedulerError) as error:
        slurm.submit(SlurmScheduler(), Path("run.sh"), "token", 1)
    assert not isinstance(error.value, slurm.RejectedError)
    client.assert_called_once()


def test_rejection_and_missing_binary_are_definite_failures(client: MagicMock) -> None:
    client.side_effect = [
        reply("", "sbatch: error: Batch job submission failed: Invalid account", 1),
        FileNotFoundError("sbatch"),
    ]
    for message in ("Invalid account", "Cannot launch"):
        with pytest.raises(slurm.RejectedError, match=message):
            slurm.submit(SlurmScheduler(), Path("run.sh"), "token", 1)


def test_inspect_arrays_filters_steps_and_prefers_live_controller(client: MagicMock) -> None:
    client.side_effect = [
        reply(" 74_0|running\n74_3|PENDING\n"),
        reply(
            "74_0|FAILED\n74_1|CANCELLED by 1001\n74_2|TIMEOUT\n"
            "74_1.batch|FAILED\n74|COMPLETED\n75|COMPLETED\n"
        ),
    ]
    assert slurm.inspect_jobs(["74_0", "74_1", "74_2", "75", "76", "75"]) == {
        "74_0": "RUNNING",
        "74_1": "CANCELLED",
        "74_2": "TIMEOUT",
        "75": "COMPLETED",
    }
    queue, accounting = [call.args[0] for call in client.call_args_list]
    assert queue[0] == "squeue" and {"--array", "--states=all", "--format=%i|%T|%r|%N"} <= set(
        queue
    )
    assert accounting[0] == "sacct"
    assert {"--allocations", "--array", "--parsable2", "--jobs=74_1,74_2,75,76"} <= set(accounting)


def test_inspect_uses_accounting_after_controller_has_purged_job(client: MagicMock) -> None:
    client.side_effect = [
        reply("", "slurm_load_jobs error: Invalid job id specified", 1),
        reply("42|FAILED"),
    ]
    assert slurm.inspect_jobs(["42"]) == {"42": "FAILED"}


def test_inspect_batches_many_ids_and_skips_unneeded_queries(client: MagicMock) -> None:
    ids = sorted(f"12_{i}" for i in range(1001))
    client.side_effect = [
        reply("\n".join(f"{i}|PENDING" for i in ids[:1000])),
        reply(f"{ids[-1]}|PENDING"),
    ]
    assert slurm.inspect_jobs([]) == {}
    assert slurm.inspect_jobs(ids) == dict.fromkeys(ids, "PENDING")
    assert client.call_count == 2


@pytest.mark.parametrize(
    "bad", [reply("bad"), reply("42|RUNNING\n42|FAILED"), reply("", "unavailable", 1)]
)
def test_query_failure_is_not_a_terminal_state(
    client: MagicMock, bad: subprocess.CompletedProcess[str]
) -> None:
    client.return_value = bad
    with pytest.raises(slurm.SchedulerError):
        slurm.inspect_jobs(["42"])


def test_cancel_uses_exact_job_or_element_and_propagates_failure(client: MagicMock) -> None:
    client.side_effect = [reply(), reply("", "unavailable", 1)]
    slurm.cancel("99_4")
    assert client.call_args.args[0] == ["scancel", "99_4"]
    with pytest.raises(slurm.SchedulerError, match="unavailable"):
        slurm.cancel("99")
    assert client.call_args.args[0] == ["scancel", "99"]


@pytest.mark.parametrize("invalid", ["", "--all", "42_0,43", "42.batch", "42_[1-3]", "42\n"])
def test_reject_unsafe_job_selections(client: MagicMock, invalid: str) -> None:
    with pytest.raises(slurm.SchedulerError):
        slurm.cancel(invalid)
    with pytest.raises(slurm.SchedulerError):
        slurm.inspect_jobs(["42", invalid])
    client.assert_not_called()
