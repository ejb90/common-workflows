# Workflow models and validation

## Define the tree

| Model | Required fields | Common options |
| --- | --- | --- |
| `Task` | `name` and either non-empty `commands` or `archive_from` with `archive` | `key`, `path`, [`share_with`](../guides/files.md#share-a-task-directory), `inputs`, `outputs`, `scheduler`, `result`, `restart`, `checkpoints`, `retry`, `archive` |
| `Workflow` | `name`, non-empty `tasks` | Shared step fields plus `mode`, `failure`, `success`, `max_parallel` and root-only `database` and `result_store` |
| [`Parametrisation`](helpers.md#expand-a-task-with-parameters) | `values` | `bindings` for task fields |
| [`ParameterSpace`](helpers.md#run-a-parameter-grid) | `name`, `template`, `axes` | Workflow settings including `max_parallel` |
| [`Suite`](helpers.md#run-a-suite-of-models) | `name`, `workflow`, `directories` | Workflow settings plus discovery and selection filters |
| [`Database`](../concepts/database.md) | `path` to a new local file | `backend` defaults to `"sqlite"` |
| [`Archive`](../guides/files.md#archive-outputs) | `name`, `destination` | `outputs` selects exact declared paths. [`include` and `exclude`](../guides/files.md#filter-outputs-with-glob-patterns) filter paths by glob. Set `compression="gzip"` for a tarball. `container` and `contents` take `ArchiveMetadata`. |
| [`ArchiveMetadata`](../guides/files.md#set-archive-permissions-and-ownership) | None | `mode`, `directory_mode`, `owner`, `group`. Use `directory_mode` for archive contents only. |
| `BashScheduler` | None in Python | `name`, `wallclock` in seconds or as a duration |

See [concepts](../concepts.md) for admission and success rules. Tasks and workflows inherit their common fields from `Step`.

::: common_workflows.Step

::: common_workflows.Task

::: common_workflows.Workflow

::: common_workflows.Database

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
