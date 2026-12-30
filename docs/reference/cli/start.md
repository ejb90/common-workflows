# Start a run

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

A YAML layer may contain only a top-level `cfg` mapping. Pass a settings file
before or after the workflow file to select values for `{{ cfg.name }}`
references. A `cfg` value may read one named environment variable with
`{$env: NAME}`. The resolved values are fixed when the specification loads.
The JSON preview adds `cfg` for the effective values and `config_references`
to map rendered fields to their `cfg` keys; the saved run snapshot records
the same data. See [configuration values](../../examples/yaml.md#configuration-values)
for quoting and path rules.

For a command value that changes between task attempts, use
`{$env: NAME, bind: attempt}` and reference it directly in `commands`.
The dry-run command contains a `{{attempt:NAME}}` marker, or
`{{attempt:NAME:shquote}}` when shell quoting is requested. The
`attempt_inputs` list marks the input as provisional. The submission host
captures it after claiming an attempt and saves the rendered task before
staging or submission. A retry captures a new value; recovery uses the saved
one. See [bind a command value per attempt](../../examples/yaml.md#bind-a-command-value-per-attempt).

| Argument or option | Effect |
| --- | --- |
| `YAML_FILE...` | Merge one or more YAML files from left to right. |
| `--spec PATH` | Repeat for each YAML layer in order. Use either this option or positional files for all layers. |
| `--python FILE:OBJECT` | Import a trusted Python workflow definition. Apply any YAML layers to it before expansion. |
| `--database PATH` | Override the root [database location](../../concepts/database.md) with a new SQLite file on local disk. |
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
or paused run returns exit code zero. A [Slurm handoff](../../guides/slurm.md) also
returns zero with status `running`. By default, run `reconcile DIRECTORY --apply`
on the submission host after jobs finish. Sites that support an end-of-job
callback can enable [automatic mediation](../../guides/slurm.md#automatic-mediation).
A failed run returns a nonzero exit code. Inspect individual steps too if your success
policy allows some failures.

When a task [publishes a simulation result](../../concepts/results.md),
`conduct` prints its address and result ID. Use that ID in the next task’s
`restart.result` field. See the [three-run example](../../examples/cookbook/runs/results.md).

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

### Preview an iterator

```sh
common-workflows conduct examples/iterator.yaml --dry-run --compact
```

The [search preview](../../concepts/iteration.md#preview-the-search) shows
the first candidate and the tasks in one evaluation. Omit `--compact`
for the JSON `iterators` mapping keyed by full address. Each entry gives
the evaluation budget in `max_evaluations` and the upper bound on body task
executions before retries in `max_task_executions`. Future evaluations have
no assigned addresses at preview time.

### Preview a parameter grid

Supply a [Python or YAML definition](../../examples/cookbook/grid.md) and any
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

Use the [sample suite](../../examples/yaml.md#run-a-model-suite) to preview the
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
