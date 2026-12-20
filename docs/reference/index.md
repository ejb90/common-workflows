# Python API

Import these names from `common_workflows`. The examples use [pathlib.Path](https://docs.python.org/3/library/pathlib.html) for directories and file names. Start with the [examples](../examples/cookbook.md) for complete workflows.

## Define the tree

| Model | Required fields | Common options |
| --- | --- | --- |
| `Task` | `name` and either non-empty `commands` or `archive_from` with `archive` | `key`, `path`, `inputs`, `outputs`, `scheduler`, `result`, `restart`, `checkpoints`, `retry`, `archive` |
| `Workflow` | `name`, non-empty `tasks` | Shared step fields plus `mode`, `failure`, `success`, `max_parallel` and root-only `database` and `result_store` |
| [`Parametrisation`](#expand-a-task-with-parameters) | `values` | `bindings` for task fields |
| [`ParameterSpace`](#run-a-parameter-grid) | `name`, `template`, `axes` | Workflow settings including `max_parallel` |
| [`Suite`](#run-a-suite-of-models) | `name`, `workflow`, `directories` | Workflow settings plus discovery and selection filters |
| [`Database`](../concepts/database.md) | `path` to a new local file | `backend` defaults to `"sqlite"` |
| [`Archive`](../guides/files.md#archive-outputs) | `name`, `destination` | `outputs` selects declared paths. Omit it for all outputs. |
| `BashScheduler` | None in Python | `name`, `wallclock` in seconds or as a duration |

See [concepts](../concepts.md) for admission and success rules. Tasks and workflows inherit their common fields from `Step`.

::: common_workflows.Step

::: common_workflows.Task

::: common_workflows.Workflow

::: common_workflows.Database

::: common_workflows.BashScheduler

For a [Slurm run](../guides/slurm.md), supply a Slurm profile and a new `shared_directory` to `conduct`. The profile validates each allocation independently. Its resource options are available through `sbatch_args()` for offline inspection.

::: common_workflows.SlurmScheduler

## Expand a task with parameters

Use `Parametrisation.expand()` to make one task per choice in list order.
Pass the list to a workflow to choose how the tasks run. Each task has its
own workspace. The original task stays unchanged.

```python
from pathlib import Path

from common_workflows import Output, Parametrisation, Task, Workflow, conduct

seeds = Parametrisation(values=[7, 11])
template = Task(
    name="sample",
    commands=['echo "$CW_PARAM_SEED" > seed.txt'],
    outputs=[Output(path="seed.txt")],
)
tasks = seeds.expand(template, name="seed")
workflow = Workflow(name="study", mode="parallel", tasks=tasks)
run = conduct(workflow, directory=Path("runs/seeds"))
assert run.status == "succeeded"
assert (run.directory / "work/study/seed-2/seed.txt").read_text().strip() == "11"
```

Scalar choices use one-based keys such as `seed-1`. To bind a scalar to a
task field, use a mapping such as `bindings={"path": "value"}` with string
choices. A relative task path goes beneath the choice key.

### Keep related settings together

Give each record a unique `key`. In this example the larger mesh always
gets eight CPUs. You can inspect the expanded tasks without contacting Slurm.

```python
from common_workflows import Input, Parametrisation, SlurmScheduler, Task

template = Task(
    name="solve",
    commands=['solve --mesh mesh.dat --cores "$CW_PARAM_CASE_CORES"'],
    inputs=[Input(source="default.dat", destination="mesh.dat")],
    scheduler=SlurmScheduler(),
)
cases = Parametrisation(
    values=[
        {"key": "small", "mesh": "small.dat", "cores": 2},
        {"key": "large", "mesh": "large.dat", "cores": 8},
    ],
    bindings={"inputs.0.source": "mesh", "scheduler.cpus_per_task": "cores"},
)
small, large = cases.expand(template, name="case")
assert large.inputs[0].source.name == "large.dat"
assert large.scheduler.cpus_per_task == 8
```

Bindings map a target to a choice field. File indices start at zero. Bind
`inputs.0.source`, `inputs.0.destination`, `outputs.0.path`, `path` or a
resource on the template's explicit scheduler. Changing a source updates
the default destination basename and preserves any explicit destination.
Both schedulers accept `scheduler.wallclock`. Slurm also accepts `nodes`,
`ntasks`, `ntasks_per_node`, `cpus_per_task`, `memory_per_node_mb`,
`memory_per_cpu_mb`, `partition` and `account` under `scheduler`.

Use quoted shell variables for command arguments. With `name="case"`,
`"$CW_PARAM_CASE"` holds the scalar value or record key. The other record
fields become variables such as `"$CW_PARAM_CASE_MESH"`. Axis and field
names start with an ASCII letter or underscore. Subsequent characters can
also include digits and hyphens. Names must remain distinct after conversion
to uppercase and replacement of hyphens with underscores. Use strings,
integers, finite floats or booleans. Each binding still has to satisfy the
target field's validation rules.

## Run a parameter grid

`ParameterSpace` creates one copy of a task or ordinary workflow for every
combination of its axes. Axes and their choices follow declaration order,
with the last axis varying fastest. Each combination has its own workspace
and a one-based key such as `case-1`.

The [parameter grid example](../examples/cookbook/grid.md) runs six
combinations in Python and YAML, with up to two admitted at a time.

Resolution builds the space automatically, including when it is nested in
another workflow. Call `workflow.build()` to populate its children before
resolution. The first successful build freezes the choices. Create a new
space to run a different grid. By default the space
runs combinations in parallel, requires all to succeed and continues
admitting combinations after a failure.

Every axis needs at least one choice. The workflow size limit includes the
space, all copies of the template and surrounding steps. For example, six
copies of a workflow containing two tasks occupy 19 steps including the
space itself. The run must fit within 10,000 steps and 32 levels.

Bindings use the same field names as single-axis expansion for the template
root. For a workflow template, prefix a descendant's field with its
slash-separated path of relative step keys and a colon. For example,
`bindings={"prepare/solve:inputs.0.source": "mesh"}` binds the first input
source on `solve` inside `prepare` to the choice record's `mesh` field.
Each workflow copy preserves its internal dependencies and file contracts.
Two axes cannot bind the same field or generate the same shell variable.
For correlated changes, keep the values in a single keyed record.

The resolved snapshot records the grid under `parameter_spaces`, indexed by
the space's address. Each entry stores the ordered axis names in `axes` and
the ordered `combinations`. A combination stores its child `key` and a
`values` mapping from axis names to typed choices. In the example, the
fourth combination is `{"key": "case-4", "values": {"mesh": "fine", "seed": 1}}`.

Use a task or ordinary workflow as the template. You can also place a grid inside a
suite's workflow. In that case the suite snapshot records the grid once
under `template_parameter_spaces`, shared across selected models.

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

For YAML, see [suite definitions](../examples/yaml.md#run-a-model-suite)
and [CLI selection options](../cli.md#select-models).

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

To start from a trusted Python file and apply YAML layers, pass the files
as positional arguments and the Python entry point as a keyword argument.

```python
from pathlib import Path

from common_workflows import load_spec, resolve

workflow, origins = load_spec(Path("examples/short.yaml"), python="examples/grid.py:workflow")
assert list(resolve(workflow)) == ["study", "study/case-1", "study/case-2"]
```

The Python file executes when loaded. Place launch calls behind the main
guard to make the workflow safe to import.

::: common_workflows.load_spec

::: common_workflows.resolve

## Run and inspect

`conduct` waits for local actions. A Slurm handoff returns a running handle while the scheduler owns the submitted work. A failed command can return a `Run` with status `failed`. Check the status before reading results. Invalid definitions raise validation errors, and using an existing run directory raises `FileExistsError`.

::: common_workflows.conduct

::: common_workflows.Run

`inspect_run(directory)` returns a dictionary with run metadata, a `steps` mapping keyed by full address and an ordered `events` list. Each step includes its state, attempt ID, exit code and diagnostic detail. Use the attempt ID to find logs under `attempts/`.

::: common_workflows.inspect_run

## Task attempts

The [checkpoint recipe](../examples/cookbook/runs/retry.md) changes the
solver's inputs and commands after exit 75. See the
[retry settings](../guides/recovery.md#retry-a-failed-task) for limits,
failure selection and checkpoint fallback.

`attempts(directory, step)` returns a chronological list of dictionaries
including the current attempt. Each records `number`, `attempt`, `state`,
`commands`, `exit_code`, `job_id`, `checkpoints` and the absolute `workspace`
path. Pass an attempt ID to `diagnose(directory, attempt=attempt_id)`.
To request a single extra attempt after a confirmed failure, call
`retry(directory, step)` or pass `override=Retry(...)`.

This manual retry changes the solver command after the run has stopped.
It leaves the original exit code available to `diagnose`.

```python
from common_workflows import Output, Retry, Task, Workflow, attempts, conduct, diagnose, retry

solve = Task(name="solve", commands=["exit 75"], outputs=[Output(path="answer")])
failed = conduct(Workflow(name="study", tasks=[solve]))
assert failed.status == "failed"
fixed = retry(failed.directory, "study/solve", override=Retry(commands=["echo 42 > answer"]))
assert fixed.id == failed.id and fixed.status == "succeeded"
first, second = attempts(fixed.directory, "study/solve")
assert second["exit_code"] == 0
report = diagnose(fixed.directory, attempt=first["attempt"])
assert next(step for step in report.steps if step.address == "study/solve").exit_code == 75
```

::: common_workflows.Retry

::: common_workflows.RetryOn

::: common_workflows.CheckpointInput

::: common_workflows.attempts

::: common_workflows.retry

## Simulation results

Use the [three-run example](../examples/cookbook/runs/results.md) to
publish a result and select a parent. `run.results` maps step addresses to
published IDs. For an existing run, inspect `result_id` and `parent_result_id`
on each step in `diagnose(directory).steps`.

`LocalResultStore(root).get(result_id)` checks the manifest and returns a
`SimulationResult`. Use `verify(result_id)` to check all files too. Version 1
records `id`, `name`, `run_id`, `address`, `attempt`, `parent_id` and `metadata`.
The `inputs` mapping uses destination paths as keys. The `artifacts` mapping
uses the names you chose. Each entry has `path`, `kind`, `size_bytes` and
`sha256`. For directories, the size sums the file sizes and the digest
covers names and content recursively.

To check a subset without staging files, call
`store.verify_selected(result_id, inputs=["increment.txt"], artifacts=["checkpoint"])`.
Supply both lists, using `[]` for an empty selection. The method raises
on a missing or changed entry. `store.materialize(result_id, destination,
inputs=["increment.txt"], artifacts=["checkpoint"])` copies those entries
into a directory without replacing existing files. Both operations belong
to the `ResultStore` protocol. The runner uses the local implementation.

::: common_workflows.Result

::: common_workflows.Restart

::: common_workflows.SimulationResult

::: common_workflows.Artifact

::: common_workflows.ResultStore

::: common_workflows.LocalResultStore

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

Use `resume` for a paused run, `cancel` to request termination and `reconcile` to inspect interrupted work. The latter returns a list of messages and defaults to a preview. To retry a failed task in the same run, use `retry`. To fork a new run, use `conduct` with `prior` and `start_at`. See [restart and recovery](../guides/recovery.md).

::: common_workflows.resume

::: common_workflows.cancel

::: common_workflows.reconcile

## Schedule an archive task

Set `archive_from` to the full workflow address of a producer that is
guaranteed to finish before the archive task. Set `archive` to one or more
profiles selecting the producer's declared outputs. Omit `commands`, `inputs`,
`outputs`, `checkpoints`, `result` and `restart`. You can set `scheduler`,
a timeout and a retry policy. Retry policies for archive tasks cannot override
commands or inputs.

See the [scheduled archive example](../examples/cookbook/runs/archive-step.md).

## Archive a stored result

`archive_result(result_id, *, result_store, destination, artifacts=None, name="default")`
returns the archive directory as a `Path`. Supply the local result store and
archive root as paths. `artifacts` selects published artifact names. Omit it
to copy all published artifacts. The producing run directory is optional.

```python
from pathlib import Path

from common_workflows import archive_result, conduct, load_spec

workflow, _ = load_spec(Path("examples/results.yaml"))
run = conduct(workflow)
archive = archive_result(
    run.results["study/solve"],
    result_store=Path(".common-workflows/results"),
    destination=Path("archives"),
    artifacts=["checkpoint"],
    name="checkpoint-only",
)
```

The function verifies the stored artifact checksums and writes
`<destination>/<result_id>/<name>/manifest.json` and the selected artifacts
under `files/`. A repeat verifies and reuses a matching archive. Conflicting
or altered contents raise an error. See the
[stored result example](../examples/cookbook/runs/archive.md#archive-by-result-id).
