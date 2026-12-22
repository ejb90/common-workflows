"""Slurm array selection and immutable, shared-filesystem Bash submissions."""

import json
import shlex
from dataclasses import dataclass
from pathlib import Path

from .engine import Steps
from .models import SlurmScheduler, Task, Workflow


@dataclass(frozen=True)
class Callback:
    """Only this notification crosses from compute node to submission host."""

    directory: Path
    run_id: str
    command: tuple[str, ...]
    timeout: int

    def message(self, attempt: str) -> str:
        return json.dumps(
            {
                "version": 1,
                "directory": str(self.directory),
                "run_id": self.run_id,
                "attempt": attempt,
            }
        )


def group(steps: Steps, addresses: list[str]) -> list[list[str]]:
    """Pack eligible siblings in submission order, splitting at each site's limit."""
    if len(set(addresses)) != len(addresses):
        raise ValueError("Duplicate task in submission")
    groups: list[list[str]] = []
    open_groups: dict[tuple[str, SlurmScheduler], list[str]] = {}
    for address in addresses:
        task = steps[address]
        profile = task.scheduler
        parent = address.rpartition("/")[0]
        workflow = steps.get(parent)
        if not (
            isinstance(task, Task)
            and isinstance(profile, SlurmScheduler)
            and profile.array
            and isinstance(workflow, Workflow)
            and workflow.mode == "parallel"
        ):
            groups.append([address])
            continue
        key = (parent, profile)
        limit = min(profile.max_array_size, workflow.max_parallel or profile.max_array_size)
        if key not in open_groups or len(open_groups[key]) >= limit:
            open_groups[key] = []
            groups.append(open_groups[key])
        open_groups[key].append(address)
    return groups


# Literal case arms bind an index to its attempt without evaluating shell
# arithmetic, parsing paths with whitespace, or needing a JSON reader on nodes.
_RUN = r"""
    *) echo "Invalid or missing Slurm array index" >&2; exit 64 ;;
esac

# Never overwrite the first execution's evidence on a duplicate launch.
mkdir "$attempt/started" || exit 75
finish() {
    rc=$?
    trap - EXIT
    set +e
    if printf '%s\n' "$rc" > "$attempt/exit.tmp" && mv "$attempt/exit.tmp" "$attempt/exit"; then
        @NOTIFY@
    else
        echo "Could not publish exit receipt" >&2
    fi
    exit "$rc"
}
trap finish EXIT
exec > "$attempt/stdout" 2> "$attempt/stderr"
cd -- "$workdir"
bash -n "$attempt/payload.sh"
bash "$attempt/payload.sh"
"""

_NOTIFY = r"""@COMMAND@ <<< "$notice" > "$attempt/callback.log" 2>&1 || {
            status=$?
            case "$status" in
                124|137) reason="timed out" ;;
                *) reason="failed" ;;
            esac
            message="Slurm mediation callback $reason ($status). Run reconcile --apply on the submission host."
            echo "$message" >> "$attempt/callback.log"
            echo "$message" >&2
        }"""


def _identifier(value: str) -> None:
    if not value or value in {".", ".."} or "/" in value or not value.isprintable():
        raise ValueError(f"Invalid submission identifier {value!r}")


def write_batch(
    shared: Path,
    token: str,
    entries: list[tuple[str, str, Path, str]],
    *,
    callback: Callback | None = None,
) -> Path:
    """Freeze an index map, payloads and wrapper before the caller runs sbatch.

    Each entry holds a step address, unique attempt ID, absolute working directory
    and rendered payload. Only multi-entry batches require an array index.
    """
    _identifier(token)
    if not entries:
        raise ValueError("Empty Slurm submission")
    if len({item[1] for item in entries}) != len(entries):
        raise ValueError("Duplicate attempt in submission")
    for _, attempt, workdir, payload in entries:
        _identifier(attempt)
        if not workdir.is_absolute() or "\0" in str(workdir):
            raise ValueError(f"Expected an absolute work directory: {workdir}")
        if not payload.strip() or "\0" in payload:
            raise ValueError("Invalid Bash payload")

    shared = shared.absolute()
    batch = shared / "batches" / token
    attempts = shared / "attempts"
    if batch.parent.is_symlink() or attempts.is_symlink():
        raise ValueError("Submission directories cannot be symbolic links")
    batch.mkdir(mode=0o700, parents=True)
    index = []
    default = "0" if len(entries) == 1 else ""
    lines = ["#!/usr/bin/env bash", "set -eu", f'case "${{SLURM_ARRAY_TASK_ID-{default}}}" in']
    for number, (address, attempt, workdir, payload) in enumerate(entries):
        directory = attempts / attempt
        directory.mkdir(mode=0o700, parents=True)
        script = directory / "payload.sh"
        script.write_text(payload, encoding="utf-8")
        script.chmod(0o400)
        index.append(
            {"index": number, "address": address, "attempt": attempt, "workdir": str(workdir)}
        )
        notice = f"notice={shlex.quote(callback.message(attempt))}; " if callback else ""
        lines.append(
            f"    {number}) attempt={shlex.quote(str(directory))}; "
            f"{notice}workdir={shlex.quote(str(workdir))} ;;"
        )

    manifest = batch / "index.json"
    manifest.write_text(json.dumps(index, indent=2) + "\n", encoding="utf-8")
    manifest.chmod(0o400)
    wrapper = batch / "run.sh"
    notify = ":"
    if callback:
        command = shlex.join(
            ["timeout", "-k", "1s", "--", f"{callback.timeout}s", *callback.command]
        )
        notify = _NOTIFY.replace("@COMMAND@", command)
    wrapper.write_text("\n".join(lines) + _RUN.replace("@NOTIFY@", notify), encoding="utf-8")
    wrapper.chmod(0o500)
    return wrapper
