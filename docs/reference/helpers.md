# Workflow helpers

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
and [CLI selection options](cli/start.md#select-models).
