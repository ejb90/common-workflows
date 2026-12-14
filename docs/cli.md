# Command line

The base installation includes `common-workflows`. From a checkout, prefix
each command with `uv run`. The examples use the checkout's
[YAML files](examples/yaml.md) and fresh local directories.

```sh
common-workflows --help
common-workflows conduct --help
```

!!! warning "Local execution"
    Run only trusted specifications. Bash runs with your permissions.
    Keep the SQLite run directory on local disk and leave the foreground
    launcher running while jobs execute.

## conduct

Preview the resolved tree and scripts, then run up to the end of the parallel
group. A successful pause leaves the reduction waiting.

```sh
common-workflows conduct examples/local.yaml --dry-run
common-workflows conduct examples/local.yaml --directory runs/demo --jobs 2 --stop-after demo/squares
```

| Argument or option | Effect |
| --- | --- |
| `FILE...` | Merge one or more YAML files from left to right. |
| `--directory PATH` | Create a new run here. The default is a unique directory under `.common-workflows/`. |
| `--shared-directory PATH` | Required for Slurm. Create a new shared workspace outside the local SQLite run directory. |
| `--jobs N` | Allow up to N concurrent local actions. The default is 4 and the minimum is 1. |
| `--dry-run` | Print JSON with the resolved workflow, origins, warnings and scripts. Check requested boundaries and reuse evidence without creating a run or launching commands. |
| `--stop-after ADDRESS` | Pause after this step or subtree succeeds, before releasing successors. |
| `--prior PATH` and `--start-at ADDRESS` | Fork a previous run into a fresh directory and execute from the selected step. Supply both options together. |

Use full addresses including the root. Select an entire parallel group such
as `demo/squares` for a boundary. Choosing just `demo/squares/left` would
leave the other branch ambiguous.

`conduct` and `resume` print the status, run ID and directory. A successful
or paused run returns exit code zero. A [Slurm handoff](guides/slurm.md) also
returns zero with status `running`. Run `reconcile DIRECTORY --apply` on the
submission host after jobs finish. A failed run returns a nonzero exit code. Inspect individual steps too if your success
policy allows some failures.

## viz

Pass the run **directory** to inspect saved state. The default tree shows
each step's state, attempt ID and diagnostic detail.

```sh
common-workflows viz runs/demo
common-workflows viz runs/demo --table
common-workflows viz runs/demo --timeline
common-workflows viz runs/demo --json
```

Choose `--table` for full addresses and exit codes, `--timeline` for ordered
events or `--json` for automation. The JSON report includes `status`, a
`steps` mapping keyed by address and an `events` list. A task's attempt ID
locates its logs under `attempts/ATTEMPT/stdout` and `attempts/ATTEMPT/stderr`
inside the run directory.

## resume

Continue a paused run in place. The launcher checks saved evidence and uses
the stored specification, so editing the original YAML does not change this
run. Use `--jobs N` to set the concurrency limit for this invocation.

```sh
common-workflows resume runs/demo --jobs 2
cat runs/demo/work/demo/total/answer.txt
```

The result is `13`. To run just the reduction again, fork with `conduct`.
This checks the prerequisite definitions, inputs and declared outputs,
then copies reusable artifacts into the new directory. The original stays
intact.

```sh
common-workflows conduct examples/local.yaml --prior runs/demo --start-at demo/total --directory runs/repeated
common-workflows viz runs/repeated --table
```

## mediate

The local Bash wrapper calls this command automatically. Slurm tasks require `reconcile --apply` to check scheduler evidence. To replay one saved exit
receipt manually, use the **attempt ID** of a launched task from `viz`.
For example, set `ATTEMPT` to the ID for `demo/total` before running this
command.

```sh
common-workflows mediate runs/demo "$ATTEMPT"
```

The command reads `attempts/ATTEMPT/exit`. A zero exit queues output checks,
a nonzero exit records failure and a repeated report prints `ignored`.
If the launcher has stopped, use `reconcile` to process pending work.

## reconcile

Preview recovery first. Add `--apply` to replay receipts, repeat interrupted
checks and run pending actions. `--jobs N` controls local concurrency.

```sh
common-workflows reconcile runs/demo
common-workflows reconcile runs/demo --apply --jobs 2
```

An unresolved attempt may still be running. Only after confirming it has
stopped, use `--apply --fail-attempt ATTEMPT` to record a failure for an
unresolved attempt. This may release more work under a continue policy.
See the [recovery guide](guides/recovery.md) before intervening.

## cancel

To stop an active run, open a second terminal and supply its directory.

```sh
common-workflows cancel runs/demo
common-workflows viz runs/demo --table
```

Cancellation stops admission and asks the foreground launcher to terminate
running tasks. A `cancelling` status means confirmation is pending. If the
launcher has gone away, inspect the processes and use the recovery guide.
A completed run keeps its existing status.
