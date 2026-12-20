# Pause, restart and recover a run

![A fork validates prerequisites before creating a new run](../diagrams/restart.svg)

Start with `uv run common-workflows viz DIRECTORY --table`. Check the run status, the last step that started and any failure detail. Choose the action that fits the state of the run.

| Situation | Action | Where work continues |
| --- | --- | --- |
| A planned pause succeeded | [Resume](#pause-and-resume) | Same run, saved specification |
| A task failed or you want to change later commands | [Fork](#fork-from-a-step) | New run, selected step and successors |
| The launcher exited unexpectedly | [Reconcile](#recover-an-interrupted-run) | Same run, using recorded evidence |
| Running work should stop | [Cancel](#cancel-a-run) | The current run closes admission |

For [Slurm jobs](slurm.md), keep the local database and shared workspace separate. Reconcile from the original submission host. The examples below use local Bash.

Keep the run directory and its [SQLite database](../concepts/database.md) on local disk on the same host. Each example below starts independently from the repository root. Use a new directory for each `conduct` command.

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
| `pending` | The launcher handles a queued staging, execution or verification action. |
| `replay receipt` | The saved exit code is reported again. A zero exit code still requires output verification. |
| `repeat verification` | The launcher checks the outputs again. |
| `unresolved` | The attempt stays unresolved unless you explicitly confirm failure or new evidence arrives. |

### Apply a recovery decision

```sh
uv run common-workflows reconcile interrupted --apply
uv run common-workflows viz interrupted --table
```

Applying recovery can launch newly eligible tasks. If an attempt is still running, wait for it to finish and preview again. If you have confirmed that it stopped without leaving a receipt, replace `ATTEMPT_ID` below with its full ID.

```sh
uv run common-workflows reconcile interrupted --apply --fail-attempt ATTEMPT_ID
```

This records a failure and applies the workflow's failure policy. It does not kill a process or resubmit that task. To rerun it, fork at the affected step or its enclosing parallel group. See the [CLI reference](../cli.md) for the available inspection and recovery commands.
