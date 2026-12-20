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
| `--spec PATH` | Repeat for each YAML layer in order. Use either this option or positional files for all layers. |
| `--python FILE:OBJECT` | Import a trusted Python workflow definition. Apply any YAML layers to it before expansion. |
| `--database PATH` | Override the root [database location](concepts/database.md) with a new SQLite file on local disk. |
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

### Preview a parameter grid

Supply a [Python or YAML definition](examples/cookbook/grid.md) and any
override layers in order.

```sh
common-workflows conduct --python examples/grid.py:workflow --spec examples/short.yaml --dry-run
common-workflows conduct --spec examples/grid.yaml --spec examples/short.yaml --dry-run
```

Importing a Python file can execute code during a preview. Load trusted files
and put launch calls behind `if __name__ == "__main__":`. Resume and callbacks
use the saved specification.

The dry-run JSON includes an ordered list of expanded addresses in `steps`.
Each entry under `parameter_spaces` is keyed by the space's full address.
It includes an ordered `axes` list, the combination `count`, and `sources`
mapping each axis to its absolute source filename. The ordered
`combinations` list gives each child's `key`, typed `values` and full
`address`. Both previews show `study/case-1` and `study/case-2`. The seed
axis comes from `examples/short.yaml` in both.

### Select models

Use the [sample suite](examples/yaml.md#run-a-model-suite) to preview the
two production models, then narrow the selection to the fine mesh.

```sh
common-workflows conduct examples/suite.yaml --keyword production --list-models
common-workflows conduct examples/suite.yaml --keyword production --keyword fine --dry-run
```

| Option | Effect |
| --- | --- |
| `--name NAME` | Repeat to accept any exact model name. |
| `--keyword TEXT` | Repeat to search metadata keys and values by case-insensitive substring. |
| `--keyword-logic MODE` | Require all keywords (default) or any keyword. |
| `--filter-logic MODE` | When both groups are present, require both (default) or either. |
| `--list-models` | Print JSON with a count, names and directories for each suite under `selections`. |

Each supplied option overrides its YAML field for every suite in the run.
Repeated values replace the corresponding list. For example, `--name fine`
replaces `names` and keeps any YAML `keywords`. Pass `and` or `or` to either
logic option. A selection must match at least one model per suite.

`--dry-run` includes the same selections and an ordered list of expanded
step addresses in `steps`. Both previews read model definitions without
creating a run, writing a database or contacting Slurm.

## Live progress and debugging

Add `-v` for timestamped progress and committed transitions. Use `-vv` for
attempt IDs, staging, file checks and scheduler calls. Place the flags before
or after the command. Messages go to standard error, so you can redirect them
without mixing them into JSON or payload output.

```sh
common-workflows -v conduct examples/local.yaml --directory runs/trace
common-workflows diagnose runs/trace -vv --json > report.json 2> debug.log
```

Verbosity applies to this invocation. For a Slurm run, use it again on
`reconcile` to see the next scheduler queries. Local callback messages go to
`callback.log` beside the attempt's `stdout` and `stderr`.

## Limit time spent in task commands

Set `timeout` on a task in YAML or pass `PayloadTimeout` in Python. Use
`duration` for a fixed amount of elapsed time or `reserve` to subtract time
from the task's effective scheduler wallclock. Specify one mode per task.

For example, `timeout: {reserve: "00:00:30", grace: 5}` with a five-minute
wallclock gives the commands 270 seconds from payload launch. The Python
equivalent is `timeout=PayloadTimeout(reserve=30, grace=5)`. Use
`timeout: {duration: 120}` for a two-minute payload limit. Durations accept
seconds or the same duration syntax as `wallclock`. Slurm rounds the
allocation wallclock up to whole minutes before the reserve is subtracted.

Timed tasks require GNU `timeout` on the execution host. At the payload
limit it sends TERM to the command group and escalates to KILL after
`grace` seconds, which defaults to five. The reserve must exceed the grace.
If you set both a fixed duration and a scheduler wallclock, leave room for
the grace and result publication. Allow for startup time when choosing the
reserve, since the payload timer starts when the commands launch.

The local wrapper writes an exit receipt before calling `mediate`. Slurm
tasks write a receipt for submission-host reconciliation. A payload timeout
fails the task and leaves timer diagnostics in the attempt's `timeout.log`.

## diagnose

Start with the run, then select a full address or an attempt ID for timings,
file checks and untruncated paths. Inspection uses saved evidence, even when
the shared filesystem is offline. Paths describe expected locations. The
command does not check whether those files still exist.

```sh
common-workflows diagnose runs/demo
common-workflows diagnose runs/demo --step demo/total
common-workflows diagnose runs/demo --json
common-workflows diagnose runs/demo --events
common-workflows diagnose runs/demo --export
```

A zero Bash exit can accompany a failed output check. Inspect the failed
task before investigating downstream skips. A tolerated failure can appear
in a successful workflow. Policy explanations are inferred from the saved
tree. Older runs may lack timings or detailed checks.

Use `--attempt ID` to select by attempt. Selection limits steps and events.
Counts and `through_event` always describe the whole run. Choose one format.

| Option | Result |
| --- | --- |
| `--json` | Version 1 report with typed checks, paths relative to the local or shared root, timestamps and observations. |
| `--events` | JSON Lines ordered by sequence. A filtered selection may have gaps. |
| `--export` | Prints the path to a new owner-only directory under `diagnostics/` containing `report.json`, `schema.json` and `events.jsonl`. |

Check `schema_version` before consuming a report. Readers should ignore
additional fields within version 1. Exports omit commands, raw errors,
absolute run roots and log contents. Review file names, addresses and
cluster metadata before sharing. Regenerating an export leaves results
unchanged. See [Slurm observations](guides/slurm.md#inspect-slurm-evidence)
for the optional `--refresh` flag.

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
