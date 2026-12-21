# Command line

The base installation includes `common-workflows`. From a checkout, prefix
each command with `uv run`. The examples use the checkout's
[YAML files](examples/yaml.md) and fresh local directories.

```sh
common-workflows --help
common-workflows conduct --help
```

Commands use Rich Click help and errors. Human-readable run summaries,
previews, diagnostics and visualizations highlight states and next actions in
an interactive terminal. The same information remains readable when colour
is unavailable; set `NO_COLOR=1` to suppress terminal colour explicitly.
JSON and JSON Lines modes stay plain for scripts. Commands that print a path
or result ID also keep that value on its own line for easy capture.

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

The positional file argument accepts one or more YAML paths. For example,
`conduct base.yaml site.yaml` loads `base.yaml` first and then applies
`site.yaml`. Repeating `--spec` is an equivalent way to supply those ordered
YAML layers. Do not mix positional YAML paths with `--spec`. With `--python`,
the Python object supplies the base definition and any YAML layers apply to it.

| Argument or option | Effect |
| --- | --- |
| `YAML_FILE...` | Merge one or more YAML files from left to right. |
| `--spec PATH` | Repeat for each YAML layer in order. Use either this option or positional files for all layers. |
| `--python FILE:OBJECT` | Import a trusted Python workflow definition. Apply any YAML layers to it before expansion. |
| `--database PATH` | Override the root [database location](concepts/database.md) with a new SQLite file on local disk. |
| `--directory PATH` | Create a new run here. The default is a unique directory under `.common-workflows/`. |
| `--shared-directory PATH` | Required for Slurm. Create a new shared workspace outside the local SQLite run directory. |
| `--jobs N` | Allow up to N concurrent local actions. The default is 4 and the minimum is 1. |
| `-v`, `--verbose` | Show progress on stderr. Repeat for debug details. |
| `--dry-run` | Print JSON with the resolved workflow, origins, warnings and scripts. Check requested boundaries and reuse evidence without creating a run or launching commands. |
| `--dry-run --compact` | Show a short submission preview with task addresses, local or Slurm execution and possible arrays. Requires `--dry-run`. |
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

When a task [publishes a simulation result](concepts/restarts.md#simulation-results),
`conduct` prints its address and result ID. Use that ID in the next task’s
`restart.result` field. See the [three-run example](examples/cookbook/runs/results.md).

### Preview submissions

Check which tasks could share a Slurm array without contacting a scheduler.

```sh
common-workflows conduct examples/slurm.yaml --dry-run --compact
```

```text
Submission preview (dry run, nothing submitted)
study  serial
study/samples  parallel (limit 3)
study/samples/first  Slurm short  array 1[0]
study/samples/second  Slurm short  array 1[1]
study/samples/third  Slurm short  array 1[2]
study/total  Slurm short  single job
Slurm array 1 candidate  --array=0-2%2
```

The three samples are parallel siblings with the same resource request.
The candidate uses indices 0–2. The `%2` limits that array to two concurrent
tasks even though the group allows three. The reduction runs separately
after the samples finish. Actual array membership
depends on which tasks are ready together at submission time. Omit `--compact`
to inspect the full JSON, including scripts and scheduler arguments.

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

## archive-result

Archive artifacts by result ID from a local result store. The producing run
directory can be absent. The command verifies and copies the artifacts in the
calling process and prints the archive directory.

```sh
common-workflows archive-result RESULT_ID \
  --result-store .common-workflows/results --destination archives \
  --artifact checkpoint --name checkpoint-only
```

| Option | Purpose |
| --- | --- |
| `--result-store PATH` | Required path to the local store that published the result. |
| `--destination PATH` | Required archive root. Archives live at `PATH/<result_id>/<name>/`. |
| `--artifact NAME` | Select a published artifact by name. Repeat to select several, or omit to include all published artifacts. |
| `--name NAME` | Archive name. Defaults to `default`. |

Repeating a command verifies and reuses a matching archive. A conflict or
checksum mismatch returns a nonzero exit code. See the
[example using the bundled workflow](examples/cookbook/runs/archive.md#archive-by-result-id).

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

Use `viz DIRECTORY --attempts` to inspect prior attempts alongside the
current attempt. Pass an earlier ID to `diagnose DIRECTORY --attempt ID`
to inspect that attempt's evidence before a [manual retry](#retry).

### Select columns and filter steps

In the paused run from [conduct](#conduct), list the two successful tasks
and the waiting reduction. The filter uses `state` even though the table
only shows addresses and exit codes.

```sh
common-workflows viz runs/demo --table --columns address,exit \
  --filter '(state = succeeded AND exit = 0) OR state = waiting'
```

```text
         Run paused
┏━━━━━━━━━━━━━━━━━━━━┳━━━━━━┓
┃ Address            ┃ Exit ┃
┡━━━━━━━━━━━━━━━━━━━━╇━━━━━━┩
│ demo/squares/left  │ 0    │
│ demo/squares/right │ 0    │
│ demo/total         │ —    │
└────────────────────┴──────┘
```

The reduction has no exit code yet. To see where the left calculation ran,
switch to a tree and select a different set of columns.

```sh
common-workflows viz runs/demo --columns name,state,exit \
  --filter 'address contains "/squares/" AND name excludes right'
```

```text
1d156275454740fb9c4e7845f770a99c  paused
└── [context] demo  active  —
    └── [context] squares  succeeded  —
        └── left  succeeded  0
```

The run ID varies. The tree marks nonmatching parents with `[context]` so you
can trace each match back to the root. If you omit both `name` and `address`,
these parents still show their names. The table only lists matches.
Filtering also hides the run-wide problem summary. Use `diagnose` for the
full failure report.

Use a comma-separated list in display order. Unknown or repeated columns
are errors. Both views accept the same fields.

| Column | Value |
| --- | --- |
| `address` | Full step path, including the root workflow |
| `name` | Last component of the address |
| `state` | Saved workflow or task state |
| `exit` | Command exit code as text |
| `attempt` | Attempt ID |
| `job_id` | Slurm job identifier |
| `scheduler_state` | Recorded scheduler state |
| `detail` | Diagnostic detail or reuse marker |

Use `=` and `!=` for exact comparisons, and `contains` and `excludes` for
substring tests. Values are case-sensitive. Double-quote values containing
whitespace, parentheses, `=`, `!` or either quote character. Use JSON escapes
inside double quotes. For example, try `--filter 'detail contains "missing output"'`.
Keywords are case-insensitive. `NOT` binds first, then `AND`, then `OR`.
Use parentheses to change the order. Parentheses and `NOT` can nest up to
64 levels in total.

A missing value appears as `—` in selected columns and fails every comparison,
including `!=` and `excludes`. For example, `exit != 0` finds recorded nonzero
exits. `NOT (exit = 0)` also includes steps without an exit code.

### Save a view

Save this as `view.toml` to show successful steps by name and state.

```toml
[viz]
columns = ["name", "state"]
filter = "state = succeeded"
```

```sh
common-workflows viz runs/demo --config view.toml
COMMON_WORKFLOWS_VIZ_COLUMNS=address,exit common-workflows viz runs/demo --config view.toml --table
```

The second command keeps the file's filter and changes the columns.
For each setting independently, an explicit `--columns` or `--filter` wins,
followed by `COMMON_WORKFLOWS_VIZ_COLUMNS` or `COMMON_WORKFLOWS_VIZ_FILTER`,
then the file passed to `--config`, then the standard view. Environment
variables use the same syntax as the corresponding command options.

`--json` and `--timeline` ignore these environment variables and reject
explicit `--config`, `--columns` or `--filter` options.

## retry

Inspect a failed run before requesting one more attempt. Substitute the
failed task's full address and the attempt ID shown by `viz`.

```sh
common-workflows viz runs/failed --attempts
common-workflows diagnose runs/failed --attempt ATTEMPT_ID
common-workflows retry runs/failed study/solve
```

The last command uses the task's saved retry settings, or its original
settings if it has no retry policy. It can release skipped successors.
For Slurm this can submit new jobs. See [retry eligibility and checkpoint
selection](guides/recovery.md#retry-a-failed-task).

If [several parallel tasks failed](guides/recovery.md#retry-several-failed-parallel-tasks),
retry each failed address separately. The command reports the whole run's
status. Check `viz --attempts` before repeating a request, since another
failed task can keep the run failed after the selected task succeeds.

To supply your own retry settings, save a YAML mapping in `override.yaml`.
Put retry fields directly at the top level. This example assumes the
failed task declared a checkpoint called `progress`.

```yaml
inputs:
  - checkpoint: progress
    destination: seed
commands:
  - read -r n < seed
  - echo "$((n + 2))" > answer
```

Use this command **instead of** the retry above. Run only trusted overrides.
Relative external input paths in the override resolve from the invocation
directory.

```sh
common-workflows retry runs/failed study/solve --override override.yaml
```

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

For the current attempt the command reads `attempts/ATTEMPT/exit`.
A zero exit queues output checks. A nonzero exit records an attempt failure
and can trigger a retry. A duplicate report or a late callback for a
superseded attempt prints `ignored`.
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
