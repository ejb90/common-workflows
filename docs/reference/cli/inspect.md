# Inspect a run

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
unchanged. See [Slurm observations](../../guides/slurm.md#inspect-slurm-evidence)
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

For runs with iterators, `viz DIRECTORY --json` also includes an
[`iterations` list](../../concepts/iteration.md#run-and-inspect-the-search).
Each evaluation records its candidate, task attempt count and decision
summary. Use `selected_evaluation` on the converged row to locate the
winning candidate.

Use `viz DIRECTORY --attempts` to inspect prior attempts alongside the
current attempt. Pass an earlier ID to `diagnose DIRECTORY --attempt ID`
to inspect that attempt's evidence before a [manual retry](control.md#retry).

### Inspect attempt inputs

The attempt history API returns the exact saved commands and captured input
values for each execution of a task:

```python
import os
from pathlib import Path
from tempfile import TemporaryDirectory

import common_workflows as cw
from common_workflows.history import attempts
from common_workflows.specification import SpecificationMetadata

with TemporaryDirectory() as temporary:
    root = Path(temporary)
    spec = root / "workflow.yaml"
    spec.write_text("""\
cfg:
  message: {$env: CW_MESSAGE, bind: attempt}
workflow:
  name: demo
  tasks:
    - name: total
      commands: ["printf %s {{ cfg.message | shquote }} > answer.txt"]
      outputs: [{path: answer.txt}]
""")
    os.environ["CW_MESSAGE"] = "hello"
    metadata = SpecificationMetadata()
    workflow, origins = cw.load_spec(spec, metadata=metadata)
    run = cw.conduct(workflow, directory=root / "run", origins=origins, config=metadata)
    for record in attempts(run.directory, "demo/total"):
        print(record["attempt"], record["commands"], record["binding"])
```

`viz --attempts` shows attempt states; it does not print command inputs. Treat
the history values as potentially sensitive, since they came from the
submission host's environment.

### Select columns and filter steps

In the paused run from [conduct](start.md#conduct), list the two successful tasks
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
