# Python API

Import these names from `common_workflows`. The examples use [pathlib.Path](https://docs.python.org/3/library/pathlib.html) for directories and file names. Start with the [examples](../examples/cookbook.md) for complete workflows.

## Define the tree

| Model | Required fields | Common options |
| --- | --- | --- |
| `Task` | `name`, non-empty `commands` | `key`, `path`, `inputs`, `outputs`, `scheduler` |
| `Workflow` | `name`, non-empty `tasks` | Shared step fields plus `mode`, `failure`, `success`, `max_parallel` and root-only `database` |
| [`Suite`](#run-a-suite-of-models) | `name`, `workflow`, `directories` | Workflow settings plus discovery and selection filters |
| [`Database`](../concepts/database.md) | `path` to a new local file | `backend` defaults to `"sqlite"` |
| `BashScheduler` | None in Python | `name`, `wallclock` in seconds or as a duration |

See [concepts](../concepts.md) for admission and success rules. Tasks and workflows inherit their common fields from `Step`.

::: common_workflows.Step

::: common_workflows.Task

::: common_workflows.Workflow

::: common_workflows.Database

::: common_workflows.BashScheduler

For a [Slurm run](../guides/slurm.md), supply a Slurm profile and a new `shared_directory` to `conduct`. The profile validates each allocation independently. Its resource options are available through `sbatch_args()` for offline inspection.

::: common_workflows.SlurmScheduler

## Run a suite of models

`Suite` is a parallel `Workflow`. It creates one child workflow per selected
model, all in one run. Run this example in a fresh directory. It creates
two model directories before constructing the suite.

```python
from pathlib import Path

from common_workflows import Model, Suite, Task, Workflow, conduct

for name in ("baseline", "fine"):
    directory = Path("models") / name
    directory.mkdir(parents=True)
    (directory / "model.yaml").write_text(f"name: {name}\ntags: [production]\n")

template = Workflow(
    name="simulation",
    tasks=[
        Task(name="inspect", commands=['echo "$CW_MODEL_NAME"', 'ls "$CW_MODEL_INPUTS"']),
    ],
)
suite = Suite(
    name="study",
    workflow=template,
    directories=[Path("models")],
    keywords=["production"],
    max_parallel=2,
)
selected: list[Model] = suite.select()
for model in selected:
    print(model.name, model.directory)

suite.build()
run = conduct(suite, directory=Path("runs/study"))
```

The model name takes the place of the template's root name. The task addresses
are `study/baseline/inspect` and `study/fine/inspect`. By default the runner
copies each model directory into that child's `inputs/` directory. The task
reads its model name from `CW_MODEL_NAME` and the absolute path to the staged
inputs from `CW_MODEL_INPUTS`. These variables also work in nested tasks.

### Discovery and selection

`suite.discover()` lists all models. `suite.select()` returns the filtered
list. Each `Model` has a `name`, a matching occurrence `key`, its `directory`,
the remaining YAML `metadata` and a `digest` of the model file.

| Option | Behaviour |
| --- | --- |
| `directories`, `max_depth` | Search roots in order and child directories in lexical order. Depth starts at zero and defaults to a limit of five. Use `None` for unlimited depth. Stop at each directory containing `model.yaml`. |
| `exclude` | Match child directory names with case-sensitive globs. Supplying a list replaces the defaults of `.git`, `.venv`, `.tox`, `.nox`, `__pycache__` and `node_modules`. |
| `follow_symlinks` | Skip linked directories by default. Set to `True` to traverse links. Discovery lists each physical model directory once. |
| `names` | Match any supplied name exactly against the top-level `name`. |
| `keywords`, `keyword_logic` | Search keys and scalar values recursively outside the top-level `name`. Matches are case-insensitive substrings. Require every keyword by default or use `keyword_logic="or"` for any keyword. |
| `filter_logic` | Require both populated filter groups by default. Use `filter_logic="or"` for either group. Empty groups impose no restriction. |

Names must be printable, nonblank single path components other than `.` and
`..`. An empty selection or duplicate selected names stops the build.

### External model inputs

When the data lives elsewhere, set `inputs` in `model.yaml` to replace the
default directory copy with [external input mappings](../guides/files.md).

```yaml title="models/baseline/model.yaml"
name: baseline
tags: [production]
inputs:
  - source: /prod/data/my-suite/baseline/*
    glob: true
    destination: inputs
```

Relative sources resolve beside `model.yaml`. Use destinations under `inputs/`
to make files available through `CW_MODEL_INPUTS`. The runner stages the model
file separately at the model workflow root. Reserve `model.yaml` there when
choosing destinations. Each discovered model exposes the resolved mappings
as `inputs`.

### Building and running

`suite.build()` fills the suite's children in place and returns `None`.
Calling it again keeps the built selection. You can also pass an unbuilt
suite directly to `conduct` or nest it in another workflow. The default
`failure="continue"` lets other models run after a failure. With the default
`success="all"`, every model must succeed for the suite to pass.

The template's `path`, if set, goes under each model's directory. Internal
producer references resolve within the same model. Configure `database` only
on the run's root, leaving it unset on the template. Resuming a run uses the
saved model selection even if new model directories have appeared. Keep the
original inputs available and unchanged. Resume still verifies input hashes
for active and completed steps, and pending steps may need to stage files.

For complete runs with the bundled sample data, see the
[model suite examples](../examples/cookbook.md#model-suites).

Suite construction currently uses Python. A YAML `suite` section and CLI
options for selecting and listing models are planned.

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
