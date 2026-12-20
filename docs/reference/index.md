# Python API

Import these names from `common_workflows`. The examples use [pathlib.Path](https://docs.python.org/3/library/pathlib.html) for directories and file names. Start with the [examples](../examples/cookbook.md) for complete workflows.

## Define the tree

| Model | Required fields | Common options |
| --- | --- | --- |
| `Task` | `name`, non-empty `commands` | `key`, `path`, `inputs`, `outputs`, `scheduler` |
| `Workflow` | `name`, non-empty `tasks` | Shared step fields plus `mode`, `failure`, `success`, `max_parallel` |
| `BashScheduler` | None in Python | `name`, `wallclock` in seconds or as a duration |

See [concepts](../concepts.md) for admission and success rules. Both concrete step types inherit their common fields from `Step`.

::: common_workflows.Step

::: common_workflows.Task

::: common_workflows.Workflow

::: common_workflows.BashScheduler

For a [Slurm run](../guides/slurm.md), supply a Slurm profile and a new `shared_directory` to `conduct`. The profile validates each allocation independently. Its resource options are available through `sbatch_args()` for offline inspection.

::: common_workflows.SlurmScheduler

## Declare file contracts

Use [input staging and output checks](../guides/files.md) to make dependencies explicit. An external input needs a source. A producer input also needs the full producer address. An output needs a path relative to its step.

::: common_workflows.Input

::: common_workflows.Output

::: common_workflows.MtimeCheck

### Python 3.14 template strings

On Python 3.14 or newer, task and workflow paths, input sources and destinations,
and output paths also accept native t-strings.

```python title="Python 3.14+"
from types import SimpleNamespace

from common_workflows import Task

cfg = SimpleNamespace(work_dir="cases")
step = Task(name="step1", path=t"{cfg.work_dir}/step1", commands=["true"])
```

Python evaluates the interpolations when creating the template. The model
applies Python's string conversions and format specifications, then validates
the resulting path. Run snapshots store the concrete path. On Python 3.12 and
3.13, use a plain string, f-string or `Path`. YAML continues to use plain strings.
For input locations that depend on the composed workflow, use the
[staging-time source placeholders](../guides/files.md#stage-matching-files-and-set-copy-metadata).

## Load and validate

`load_spec` returns a workflow and its field origins. Pass that origin map to `conduct` to preserve it in the run snapshot. Use `resolve` for inspection and pass the original workflow to `conduct`, which resolves paths itself.

```python
from pathlib import Path
from common_workflows import conduct, load_spec, resolve

workflow, origins = load_spec(Path("examples/local.yaml"), Path("examples/override.yaml"))
steps = resolve(workflow)
assert steps["demo/total"].path == Path("demo/total")
print(origins["tasks.right.commands"])

run = conduct(workflow, origins=origins)
assert run.status == "succeeded"
```

::: common_workflows.load_spec

::: common_workflows.resolve

## Run and inspect

`conduct` waits for local actions. A Slurm handoff returns a running handle while the scheduler owns the submitted work. A failed command can return a `Run` with status `failed`. Check the status before reading results. Invalid definitions raise validation errors, and using an existing run directory raises `FileExistsError`.

::: common_workflows.conduct

::: common_workflows.Run

`inspect_run(directory)` returns a dictionary with run metadata, a `steps` mapping keyed by full address and an ordered `events` list. Each step includes its state, attempt ID, exit code and diagnostic detail. Use the attempt ID to find logs under `attempts/`.

::: common_workflows.inspect_run

## Diagnose and export

Configure standard Python logging before launching the workflow. Use
`logging.INFO` for progress or `logging.DEBUG` for the same detail as `-vv`.

```python
import logging
from pathlib import Path
from common_workflows import (
    DiagnosticReport,
    conduct,
    diagnose,
    export_diagnostics,
    load_spec,
)

logging.basicConfig()
logging.getLogger("common_workflows").setLevel(logging.DEBUG)
workflow, origins = load_spec(Path("examples/local.yaml"))
run = conduct(workflow, origins=origins)
report = diagnose(run.directory, step="demo/total")
task = report.steps[0]
print(task.state, task.reason, report.path(task.paths["stderr"]))
folder = export_diagnostics(run.directory)
saved = DiagnosticReport.model_validate_json((folder / "report.json").read_text())
assert saved.run_id == report.run_id
```

`report.path()` expands paths using roots known to the inspecting process.
Portable reports omit those roots. Use the relative paths in an imported
report. For an acknowledged Slurm job, `refresh=True` saves new observations
on the submission host. See [diagnose](../cli.md#diagnose) for export scope.

::: common_workflows.diagnose

::: common_workflows.export_diagnostics

## Control a run

Use `resume` for a paused run, `cancel` to request termination and `reconcile` to inspect interrupted work. The latter returns a list of messages and defaults to a preview. To retry a failed step, use `conduct` with `prior` and `start_at`. See [restart and recovery](../guides/recovery.md).

::: common_workflows.resume

::: common_workflows.cancel

::: common_workflows.reconcile
