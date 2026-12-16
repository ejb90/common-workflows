"""Slurm CLI adapter for one cluster, with no implicit submission retries."""

import logging
import os
import re
import shutil
import subprocess
from itertools import batched
from pathlib import Path

from .models import SlurmScheduler


class SchedulerError(RuntimeError):
    """The scheduler operation failed or its outcome is uncertain."""


class RejectedError(SchedulerError):
    """No job was created. The request was invalid or explicitly rejected."""


def preflight() -> None:
    """Check the launch host for client programs without contacting a controller."""
    missing = [cmd for cmd in ("sbatch", "squeue", "sacct", "scancel") if not shutil.which(cmd)]
    if missing:
        raise SchedulerError(f"Missing Slurm commands on PATH: {', '.join(missing)}")


# A lost RPC reply can make sbatch fail after the controller accepted a job.
# Treat unfamiliar errors conservatively, even if the program exited nonzero.
_REJECTION = re.compile(
    r"rejected|denied|invalid (?:account|partition|qos|time limit|job array|node count)"
    r"|unrecognized option|violates accounting|requested node configuration is not available"
    r"|more processors requested than permitted|unable to open file|does not look like a batch script",
    re.IGNORECASE,
)


def _run(command: str, *args: str) -> str:
    # In particular, SBATCH_ARRAY_INX and SBATCH_WAIT would change what we dispatch.
    env = {k: v for k, v in os.environ.items() if not k.startswith(command.upper() + "_")}
    if command in {"sacct", "scontrol", "sstat", "squeue"}:
        env["TZ"] = "UTC"
        env.pop("SLURM_TIME_FORMAT", None)
    logging.getLogger(__name__).debug("Calling %s (%d arguments)", command, len(args))
    try:
        result = subprocess.run(
            [command, *args],
            stdin=subprocess.DEVNULL,
            capture_output=True,
            text=True,
            check=False,
            timeout=30,
            env=env,
        )
    except subprocess.TimeoutExpired as exc:
        raise SchedulerError(f"{command} timed out, outcome unknown") from exc
    except (FileNotFoundError, PermissionError) as exc:
        error = RejectedError if command == "sbatch" else SchedulerError
        raise error(f"Cannot launch {command}: {exc}") from exc
    except (OSError, UnicodeError, ValueError) as exc:
        raise SchedulerError(f"{command} failed: {exc}") from exc
    if result.returncode:
        detail = result.stderr.strip() or result.stdout.strip()
        message = f"{command} exited {result.returncode}: {detail}"
        if command == "squeue" and "invalid job id" in detail.lower() and not result.stdout.strip():
            # Finished jobs may already have left the controller. Check accounting.
            return ""
        if (
            command == "sbatch"
            and result.returncode > 0
            and not result.stdout.strip()
            and _REJECTION.search(detail)
        ):
            raise RejectedError(message)
        raise SchedulerError(message)
    return result.stdout.strip()


def array_argument(profile: SlurmScheduler, count: int) -> str:
    """Return the zero-based array specification for a multi-element submission."""
    limit = f"%{profile.array_parallelism}" if profile.array_parallelism else ""
    return f"--array=0-{count - 1}{limit}"


class Submission(str):
    """Numeric allocation ID, optionally qualified by sbatch's cluster."""

    cluster: str | None


def submit(profile: SlurmScheduler, script: Path, token: str, count: int) -> str:
    """Submit once and return the numeric ID shared by all elements of this allocation."""
    if count < 1 or (count > 1 and (not profile.array or count > profile.max_array_size)):
        raise RejectedError(f"Invalid array size {count} for profile {profile.name}")
    script = script.absolute()
    # Slurm expands percent sequences in log paths, including the directory.
    log_dir = str(script.parent).replace("%", "%%")
    pattern = "%A_%a" if count > 1 else "%j"
    args = [
        "--parsable",
        "--no-requeue",
        f"--job-name={token}",
        f"--chdir={script.parent}",
        f"--output={log_dir}/slurm-{pattern}.out",
        f"--error={log_dir}/slurm-{pattern}.err",
        *profile.sbatch_args(),
    ]
    if count > 1:
        args.append(array_argument(profile, count))
    receipt = _run("sbatch", *args, str(script))
    match = re.fullmatch(r"([1-9][0-9]*)(?:;[^;\s]+)?", receipt)
    if match is None:
        raise SchedulerError(f"Unrecognised sbatch receipt {receipt!r}, outcome unknown")
    job = Submission(match[1])
    job.cluster = receipt.partition(";")[2] or None
    return job


def _validate_id(job_id: str) -> None:
    if not re.fullmatch(r"[1-9][0-9]*(?:_[0-9]+)?", job_id):
        raise SchedulerError(f"Invalid Slurm job ID: {job_id!r}")


def cancel(job_id: str, *, token: str | None = None) -> None:
    """Request cancellation of a job, entire array or individual array element."""
    _validate_id(job_id)
    filters = ["--ctld", f"--name={token}"] if token else []
    _run("scancel", *filters, job_id)


def _states(
    output: str, requested: set[str], source: str, evidence: dict[str, dict[str, str]] | None
) -> dict[str, str]:
    states: dict[str, str] = {}
    for line in output.splitlines():
        identifier, separator, raw = line.partition("|")
        job_id = identifier.strip()
        fields = raw.split("|")
        raw = fields[0]
        if not separator or not raw.strip():
            raise SchedulerError(f"Malformed Slurm job status: {line!r}")
        if job_id in requested:
            # sacct can append the cancelling user, e.g. CANCELLED by 1234.
            state = raw.split()[0].rstrip("+").upper()
            if not re.fullmatch("[A-Z_]+", state) or states.get(job_id, state) != state:
                raise SchedulerError(f"Ambiguous Slurm job status: {line!r}")
            states[job_id] = state
            if evidence is not None:
                names = (
                    ("reason", "nodes")
                    if source == "squeue"
                    else ("exit", "derived_exit", "elapsed_seconds", "reason")
                )
                evidence[job_id] = {
                    "source": source,
                    "state": state,
                    **{k: v for k, v in zip(names, fields[1:], strict=False) if v and v != "None"},
                }
    return states


def inspect_jobs(
    job_ids: list[str], *, evidence: dict[str, dict[str, str]] | None = None
) -> dict[str, str]:
    """Return exact live or accounting states. Omit IDs awaiting accounting evidence."""
    requested = set(job_ids)
    for job_id in requested:
        _validate_id(job_id)
    result = {}
    # Limit argv length while avoiding an RPC per array element.
    for batch in batched(sorted(requested), 1000):
        live = _run(
            "squeue",
            "--array",
            "--states=all",
            "--noheader",
            "--format=%i|%T|%r|%N",
            "--jobs=" + ",".join(batch),
        )
        result.update(_states(live, set(batch), "squeue", evidence))
        missing = set(batch).difference(result)
        if missing:
            args = (
                "--array",
                "--allocations",
                "--noheader",
                "--parsable2",
                "--jobs=" + ",".join(sorted(missing)),
            )
            try:
                history = _run(
                    "sacct",
                    *args,
                    "--format=JobID,State,ExitCode,DerivedExitCode,ElapsedRaw,Reason",
                )
            except SchedulerError as exc:
                if "invalid field" not in str(exc).lower():
                    raise
                history = _run("sacct", *args, "--format=JobID,State")
            result.update(_states(history, missing, "sacct", evidence))
    return result
