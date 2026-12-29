# Pause, restart and recover a run

![A fork validates prerequisites before creating a new run](../diagrams/restart.svg)

Start with `uv run common-workflows viz DIRECTORY --table`. Check the run status, the last step that started and any failure detail. Choose the action that fits the state of the run.

| Situation | Action | Where work continues |
| --- | --- | --- |
| A planned pause succeeded | [Resume](#pause-and-resume) | Same run, saved specification |
| A failed task needs another attempt | [Retry](#retry-a-failed-task) | Same run, fresh task workspace |
| You want to rerun a step or change later commands | [Fork](#fork-from-a-step) | New run, selected step and successors |
| A new simulation needs a published checkpoint | [Restart by result ID](../examples/cookbook/runs/results.md) | Independent run with verified copies |
| The launcher exited unexpectedly | [Reconcile](#recover-an-interrupted-run) | Same run, using recorded evidence |
| Running work should stop | [Cancel](#cancel-a-run) | The current run closes admission |

For [Slurm jobs](slurm.md), keep the local database and shared workspace separate. Reconcile from the original submission host. The examples below use local Bash.

Keep the run directory and its [SQLite database](../concepts/database.md) on local disk on the same host. Each example below starts independently from the repository root. Use a new directory for each `conduct` command.

## Retry a failed task

Use a retry when the same task can still produce its declared outputs.
For example, start the solver from a mesh, then read a saved dump on later
attempts. The [checkpoint example](../examples/cookbook/runs/retry.md)
demonstrates this switch in Python and YAML.

### Limit automatic attempts

Set `retry` on the task. Omit it to run once. The foreground launcher handles
local retry delays. For Slurm, reconcile on the submission host unless
[automatic mediation](slurm.md#automatic-mediation) is enabled. If an end-of-job
notification is missed, use `reconcile --apply` to recover.

| Field | Behaviour |
| --- | --- |
| `max_attempts` | Total attempts including the first. The default is 1. Set 4 for up to three automatic retries. |
| `delay` | Seconds before another attempt, zero by default. |
| `on` | Restrict automatic retries to selected failures. Quote `"on"` in YAML. |
| `inputs` | Replace the initial inputs, including any result restart, with a list of ordinary inputs and checkpoint references. Use `[]` to stage none. |
| `commands` | Replace the original Bash command list for retries. |
| `scheduler` | Use a different allocation on the same backend. |
| `checkpoint_policy` | `latest_valid` or `previous_attempt`. |
| `missing_checkpoint` | `fail` or `initial`. |

Without `on`, eligible failures include nonzero command exits, payload
timeouts and Slurm `FAILED`, `TIMEOUT`, `NODE_FAIL` and `PREEMPTED`.
An explicit `on` starts with all conditions disabled. Select one or more
with `exit_codes`, `timeout`, `scheduler_states` or `output_verification`.
A match on any enabled condition is enough. Use exit codes from 1 to 255.
In addition to the four default Slurm states, you can explicitly select
`BOOT_FAIL`, `DEADLINE`, `OUT_OF_MEMORY` or `REVOKED`.

The following policy retries exit 75, a payload timeout or a failed output
check after a zero exit. It waits ten seconds between attempts.

```yaml
retry:
  max_attempts: 3
  delay: 10
  "on":
    exit_codes: [75]
    timeout: true
    output_verification: true
```

A missing receipt or ambiguous submission needs [reconciliation](#recover-an-interrupted-run).
Check that repeating the commands is safe. A fresh task directory cannot
reverse changes made to external files or services.

### Select a checkpoint

Declare named `checkpoints` on the task using [output checks](files.md).
A failed attempt can leave a valid checkpoint. Use checks that detect an
incomplete dump, such as an exact size or completion marker. In retry
inputs, supply a `checkpoint` name and a workspace-relative `destination`.
Include any ordinary inputs the retry still needs. A solver can update
the staged copy in place. Choose a destination matching the declared
checkpoint path if later attempts should pick up the updated dump. Use
`fresh: true` to reject unchanged copies when a new write is required.

All requested checkpoints must come from a single attempt. The default
`latest_valid` searches backwards for a complete verified set.
`previous_attempt` restricts the search to the most recent attempt.
If none is available, the default `missing_checkpoint: fail` prevents a
launch with partial state. Choose `initial` to fall back to the entire
initial task definition, including its original inputs and commands.

### Inspect and retry manually

Use [`viz --attempts` and `diagnose --attempt`](../reference/cli/control.md#retry) to check
prior work before requesting another attempt. The current task uses its
normal working directory. Earlier workspaces move to
`attempts/<id>/work`, with checkpoint copies under
`attempts/<id>/checkpoints/<name>`. Look under the shared directory for
Slurm. Use the full attempt ID when inspecting logs or a receipt.

A manual retry requests one more attempt for a confirmed failed task in
a failed run, even after the automatic limit is exhausted. If this attempt
fails, the runner waits for another explicit request. A manual override
replaces the saved retry policy. For example, if you override only the
commands, the new attempt uses the original task inputs. Include the
checkpoint inputs in the override to continue from saved progress.

Eligible skipped successors can run after the task succeeds.
If downstream work already started, [fork](#fork-from-a-step) instead.
Use a fork for older runs whose databases lack the `attempts` table.
You can still inspect the recorded attempt in those runs.
For an independent workflow consuming a successful result, use a
[result ID](../concepts/results.md).

### Retry several failed parallel tasks

Suppose both `study/samples/left` and `study/samples/right` failed in a
parallel group with `failure: stop`. Request one task at a time.

```sh
common-workflows retry runs/study study/samples/left
common-workflows viz runs/study --attempts
```

Check the **left attempt** in the history. It can succeed while the run
remains failed because the right task still needs attention. In that case
the CLI returns a nonzero exit code for the run. On Slurm, reconcile until
the attempt finishes before deciding what to retry next.

```sh
common-workflows retry runs/study study/samples/right
common-workflows viz runs/study --attempts
```

The successful left task keeps its outputs. Once both tasks succeed, the
group can finish and release the reduction. If another operator
has already changed the run, inspect the latest history before issuing
another request. Each accepted manual retry grants an additional attempt.

Only skipped branches that have never staged work or retried can reopen
automatically. If an affected branch already staged files or has a skipped
retry, the command leaves the run unchanged. [Fork](#fork-from-a-step)
from the enclosing parallel group to start with fresh workspaces.

## Pause and resume

In the [YAML example](../examples/yaml.md), two parallel tasks calculate squares. To inspect both values before computing the total, pause after the entire `demo/squares` group.

```sh
uv run common-workflows conduct examples/local.yaml --directory review --stop-after demo/squares
uv run common-workflows viz review --table
cat review/work/demo/squares/left/square.txt
cat review/work/demo/squares/right/square.txt
uv run common-workflows resume review
cat review/work/demo/total/answer.txt
```

The intermediate values are 4 and 9. The total is 13. A stop boundary pauses only when the selected step succeeds. Use the full address, including the root key. Selecting `demo/squares/left` would cut through the parallel group, so the launcher rejects it.

```python
from pathlib import Path

import common_workflows as cw

workflow, origins = cw.load_spec(Path("examples/local.yaml"))
paused = cw.conduct(workflow, origins=origins, stop_after="demo/squares")
assert paused.status == "paused"
state = cw.inspect_run(paused.directory)
assert state["steps"]["demo/total"]["state"] == "waiting"

finished = cw.resume(paused.directory)
assert finished.id == paused.id
assert finished.status == "succeeded"
assert (finished.directory / "work/demo/total/answer.txt").read_text().strip() == "13"
```

Resume loads the saved specification, verifies its checksum and checks the recorded inputs and successful outputs. Editing the original YAML has no effect on this run. If validation fails, inspect the named prerequisites before trying again. A changed source or missing output usually means you need to fork from an earlier step.

## Fork from a step

A fork lets you rerun part of a workflow while retaining the original run. Supply `--prior` and `--start-at` together. The selected step runs again. Earlier successful steps are eligible for reuse.

For example, `examples/override.yaml` changes one operand inside the parallel group. Start at `demo/squares` to recompute both squares and then the total. Starting at `demo/total` would ask the launcher to reuse a changed prerequisite.

```sh
uv run common-workflows conduct examples/local.yaml --directory baseline
uv run common-workflows conduct examples/local.yaml examples/override.yaml \
    --prior baseline --start-at demo/squares --directory changed
cat baseline/work/demo/total/answer.txt
cat changed/work/demo/total/answer.txt
```

The first result stays at 13 and the fork produces 20. Add `--dry-run` to the second command to check the cut and inspect the merged specification before launching it.

### Reuse an expensive preparation step

Suppose the solver failed but its mesh is valid. Keep the same preparation task and replace the solver commands. The fork checks the prerequisite definitions, input sources and [declared outputs](files.md) before copying the mesh into the new run.

```python
from pathlib import Path

import common_workflows as cw

mesh = cw.Task(
    name="mesh",
    commands=["echo 256 > cells"],
    outputs=[cw.Output(path=Path("cells"), min_size=1)],
)


def case(command: str) -> cw.Workflow:
    solve = cw.Task(
        name="solve",
        inputs=[cw.Input(producer="case/mesh", source=Path("cells"))],
        commands=[command],
        outputs=[cw.Output(path=Path("result"), min_size=1)],
    )
    return cw.Workflow(name="case", tasks=[mesh, solve])


original = cw.conduct(case("exit 2"))
assert original.status == "failed"

retry = cw.conduct(
    case("cat cells > result"),
    prior=original.directory,
    start_at="case/solve",
)
assert retry.status == "succeeded"
history = cw.inspect_run(retry.directory)
assert history["prior"] == original.id
assert history["steps"]["case/mesh"]["reused"]
assert (retry.directory / "work/case/solve/result").read_text().strip() == "256"
assert cw.inspect_run(original.directory)["status"] == "failed"
```

If the mesh has changed or disappeared, start at `case/mesh`. A failed task cannot be reused even if it left a plausible file. Choose a fresh directory outside the prior run. Undeclared side effects, such as changes to an external service, may still be present when a command runs again.

## Cancel a run

From another terminal, use the run directory of the active launcher.

```sh
uv run common-workflows cancel ongoing
uv run common-workflows viz ongoing --timeline
```

Cancellation closes admission and asks the foreground launcher to terminate running local process groups. It can leave incomplete files. If the status is `cancelling`, check again for `cancelled`. If the launcher has disappeared, inspect the actual processes before assuming the commands have stopped. Use a fork to retry a cancelled run.

If you cancel during a retry delay, the pending attempt never launches.
Until the runner moves the old workspace, it stays at the original task
path under `work/`. The cancelled attempt creates no working files.
Use `viz ongoing --attempts` to find the **failed** attempt ID, then
`diagnose ongoing --attempt ATTEMPT_ID --json` to locate its workspace
and checkpoint evidence. The files belong to the attempt that wrote them.

## Recover an interrupted run

The Bash wrapper saves the exit code in `attempts/<id>/exit` before reporting it to the database. If the launcher disappears, a saved exit code can let the next launcher finish verification without running the command twice. There is no background monitor.

!!! warning "One foreground launcher per run"
    Confirm the original launcher has exited before applying recovery. A task may still be running after the launcher exits. Check its identity, logs and process state before marking an attempt failed. A missing exit file alone tells you very little.

### Inspect and preview

```sh
uv run common-workflows viz interrupted --timeline
uv run common-workflows viz interrupted --json
uv run common-workflows reconcile interrupted
```

Use the full attempt ID from the report to locate `attempts/<id>/stdout`, `stderr`, `payload.sh` and `run.sh` for a launched task. The JSON report includes the recorded PID when available. Check the PID against the command and attempt because the operating system can reuse process IDs.

| Preview | What happens with `--apply` |
| --- | --- |
| `pending` | The launcher handles queued work, including retries whose delay has elapsed. |
| `replay receipt` | The saved exit code is reported again. A zero exit code still requires output verification. |
| `repeat assessing` | Check the failed attempt's checkpoints and retry eligibility again. |
| `repeat retrying` | Finish moving the previous workspace before staging the retry. |
| `repeat verification` | The launcher checks the outputs again. |
| `unresolved` | The attempt stays unresolved unless you explicitly confirm failure or new evidence arrives. |

### Recover a lost Slurm acknowledgement

If a step is stuck in `submitting` with no job ID, the controller may already
have accepted it. On the submission host, find the full `cw-…` batch token
in the diagnostic report. Set `TOKEN` to that value and preview the match
against the **local run directory**. The preview leaves SQLite and shared
files unchanged.

```sh
common-workflows diagnose local-run
common-workflows reconcile local-run --adopt-batch "$TOKEN"
```

Before submission the host records the cluster from `scontrol show config`,
the submitting user and the time. Recovery compares the shared batch's
`index.json` with the saved addresses, attempt IDs and array indices. It
checks both `squeue` and `sacct` for the exact job name on that cluster
and the same user. The reported submission time must fall within 90 seconds
of the recorded start, measured from the start of that UTC second. This
limit applies to submission, so you can still recover a job hours later if
the scheduler retains the records. A singleton needs one matching job.
An array needs every original index under one allocation.

For example, if index 0 has finished and index 1 is pending, accounting
may show `8123_0` while the live queue shows `8123_1`. If those are the
two expected indices and the preview identifies a unique match, use the
**allocation ID** `8123` for the whole batch.

```sh
common-workflows reconcile local-run --adopt-batch "$TOKEN" --job-id 8123 --apply
```

Apply checks the evidence again under the batch lock and saves all IDs
together. An active submitter retains ownership. A stale selection cannot
overwrite another recovery decision. Repeating the same adoption is safe.
If cancellation was requested, the host can now issue `scancel` for the
allocation. Adoption itself launches no successors.

If only `8123_1` is visible, leave the batch unresolved and preview again
after accounting catches up. The same caution applies to an unavailable
query, competing allocations or a changed index map. Older runs without
saved submission identity cannot be adopted. Never infer that work stopped
from a missing match. Keep `--fail-attempt` separate from adoption.

After adoption, use ordinary reconciliation to check terminal scheduler
evidence, a zero exit receipt and verified outputs before releasing work.

```sh
common-workflows reconcile local-run
common-workflows reconcile local-run --apply
```

### Apply a recovery decision

If another worker still holds the lock for verification, checkpoint
assessment or workspace transfer, recovery skips that operation. Give the
worker time to finish, then preview again. This guard also prevents two
recovery processes from repeating the same operation at the same time.
The same protection applies to `--fail-attempt` while a local worker is
launching or running a command, or while `sbatch` is submitting a job or
array. An unacknowledged submission still needs independent confirmation
that the job stopped before you mark the attempt failed.

```sh
uv run common-workflows reconcile interrupted --apply
uv run common-workflows viz interrupted --table
```

Applying recovery can launch newly eligible tasks. If an attempt is still running, wait for it to finish and preview again. If you have confirmed that it stopped without leaving a receipt, replace `ATTEMPT_ID` below with its full ID.

```sh
uv run common-workflows reconcile interrupted --apply --fail-attempt ATTEMPT_ID
```

This records a failure without killing a process or automatically resubmitting
the task. Once the run has failed, check whether the task is eligible for a
[manual retry](#inspect-and-retry-manually). Otherwise, fork at the affected
step or its enclosing parallel group.

A preview describes a point in time. A callback, cancellation or another
recovery operation can change the run before you apply it. If the attempt
ID changes, inspect the new attempt before intervening. An old receipt
cannot complete its replacement, and replaying a callback cannot release
the same successor twice.
