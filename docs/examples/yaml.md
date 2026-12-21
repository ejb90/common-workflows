# YAML specifications

The example below runs two calculations in parallel, then adds their results.
Change one calculation in a second file to run a variation without copying the
whole workflow. Run the commands from the checkout root.

!!! warning "Trusted specifications only"
    The YAML loader rejects executable Python tags, but each task runs Bash
    commands with your permissions. Inspect every layer before execution.
    Keep secrets out of the files, preview output and saved scripts.

## Follow a result through the workflow

`examples/local.yaml`

```yaml
--8<-- "examples/local.yaml"
```

Read from the bottom up. The root `demo` runs `squares` and `total` in order.
Within `squares`, the children `left` and `right` can run concurrently. Each
gets its own working directory, so both can write `square.txt`. The two
commands in each task share a Bash session and the second can read `x`.

The `total` task identifies each producer by its **full address** and copies its
declared output under a distinct name. The default input destination is the
source basename, which would collide here. The output check requires at least
one byte in `answer.txt`.

```sh
uv run common-workflows conduct examples/local.yaml --directory runs/base
cat runs/base/work/demo/total/answer.txt
```

Expect `13` from 2² + 3². Use a fresh run directory each time.

## Change one task

`examples/override.yaml`

```yaml
--8<-- "examples/override.yaml"
```

Repeat `--spec` in merge order or pass all layers as positional files.
The two commands below use the same layers for preview and execution.

```sh
uv run common-workflows conduct --spec examples/local.yaml --spec examples/override.yaml --dry-run
uv run common-workflows conduct examples/local.yaml examples/override.yaml --directory runs/variant
cat runs/variant/work/demo/total/answer.txt
```

The result is now `20` from 2² + 4². The preview contains the resolved
`workflow`, the Bash `scripts` keyed by full address, policy `warnings` and a
map of field `origins`. Origins use absolute filenames. For this example,
the relevant entries end as follows.

| Field | Declaring file |
| --- | --- |
| `tasks.right.commands` | `examples/override.yaml` |
| `tasks.right.outputs` | `examples/local.yaml` |
| `workflow.tasks` | `examples/local.yaml` |

Files merge from left to right before names are resolved. Mappings merge
recursively, later scalars win and each list replaces the entire preceding
list. Include **all** commands or children you want to keep. Each list has one
origin. Switching between a mapping, list and scalar at the same key raises
an error.

To drop the inherited time limit, save the following as a further layer and
pass it after `examples/local.yaml`. The local profile keeps its Bash backend.

```yaml
schedulers:
  local:
    wallclock: {$remove: true}
```

Removal requires an existing key and the merged specification must still
validate. YAML nulls and empty values such as `wallclock:` are rejected.

## Reuse a definition

The `tasks`, `workflows` and `suites` sections share a namespace. Reference a definition
by name, or give each placement a distinct `key` when using the same definition
twice under one parent. This standalone example also uses a named workflow as
its root.

```yaml
tasks:
  sample:
    commands: ["echo ready > status.txt"]
    outputs: [{path: status.txt, contains: ready}]
workflows:
  checks:
    mode: parallel
    tasks:
      - {ref: sample, key: first}
      - {ref: sample, key: second}
workflow: checks
```

The addresses are `checks/first` and `checks/second`. A reference can override
only the key. Use separate definitions for different commands. An inline
workflow can also contain inline tasks.

```yaml
workflow:
  name: report
  tasks:
    - name: count
      inputs: [{source: data/values.txt}]
      commands: ["wc -l < values.txt > lines.txt"]
      outputs: [{path: lines.txt, min_size: 1}]
```

Here `data/values.txt` must exist relative to the YAML file declaring
`inputs` when the task stages. An override in another directory leaves that
base unchanged unless it replaces the input list. With `producer` set, the
source is relative to the producer's working directory. Declare the output
there and place the consumer in a later serial stage, as in `demo/total`.

## Check a specification

Use [`conduct --dry-run`](../reference/cli/start.md#conduct) before launching. The CLI and
Python API use the same workflow models. You can inspect the effective
directories and declaring files in Python without running Bash.

```python
from pathlib import Path

from common_workflows import load_spec, resolve

workflow, origins = load_spec(Path("examples/local.yaml"), Path("examples/override.yaml"))
steps = resolve(workflow)
assert steps["demo/squares/right"].path == Path("demo/squares/right")
assert Path(origins["tasks.right.commands"]).name == "override.yaml"
print(*steps, sep="\\n")
```

| Symptom | What to check |
| --- | --- |
| Unknown or ambiguous reference | Use one definition per name. Check unused templates too. |
| Duplicate key | Define the field once per mapping. Put overrides in a later file. |
| Invalid command type | Quote scalar commands such as `"true"` so YAML reads them as strings. |
| Missing backend | Set `backend: bash` or [`backend: slurm`](../guides/slurm.md) explicitly in each profile. Omitting a scheduler entirely inherits the parent profile or the local default. |
| Invalid producer | Include the root in the address. Parallel siblings have no guaranteed completion order. |
| Conflicting paths | Give siblings distinct, non-overlapping directories and inputs distinct destinations. |

Validation also rejects recursive references, empty groups and unknown fields.
The expansion budget is 10,000 steps with at most 32 levels including the
root. A preview cannot establish whether a command will succeed or produce
the expected files. Those checks happen during execution.

## Run a model suite

Choose exactly one root after merging the layers. The root can be
`workflow:`, `suite:` or `parameter_space:`. In `examples/suite.yaml`, the suite runs the named `simulation`
workflow once per model. The search path `models` is relative to the file
that declares `directories`, so it points to `examples/models` even when
another layer changes the filters.

```yaml
--8<-- "examples/suite.yaml"
```

```sh
uv run common-workflows conduct examples/suite.yaml --list-models
uv run common-workflows conduct examples/suite.yaml --name fine --directory runs/fine
cat runs/fine/work/study/fine/count/count
```

The preview lists three models. The run selects only `fine` and writes `400`.
You can also [define the template inline](cookbook/suites/first.md) or
[nest a suite](cookbook/suites/restart.md) under a workflow’s `tasks`.
To reuse a suite, put its fields under a name in `suites` and reference that
name in a task list or as the value of the `suite` root.

## Compose a parameter space

Use `parameter_space:` as the root or wrap a nested space in the same key
inside a workflow's `tasks`. The template can be an inline task or workflow
or a named definition from `tasks` or `workflows`. For example, this pipeline
runs a seed grid followed by an ordinary task.

```yaml
tasks:
  sample:
    commands: ['echo "$CW_PARAM_SEED" > seed.txt']
workflow:
  name: pipeline
  tasks:
    - parameter_space:
        name: seeds
        template: sample
        axes:
          seed: {values: [1, 2, 3]}
    - name: finish
      commands: [echo complete]
```

For a root grid, a later layer can change one axis by name. For the
[bundled grid](cookbook/grid.md), `examples/short.yaml` replaces just the
seed choices.

```yaml
--8<-- "examples/short.yaml"
```

Layers merge before expansion. Overridden axes keep their positions, and
new axes append in declaration order. The regular list replacement rule
applies to the values of an axis and to workflow child lists.

When a choice supplies an external input source, a relative path starts
beside the YAML file that declared the axis values. Another layer can
change the binding without moving that base directory. Python choices use
the working directory. The shell variable keeps the original choice text.
Sources with a producer stay relative to that producer's workspace.
