# Quickstart

Run two calculations in parallel, pause to examine their outputs, then add the results. The example uses only Bash arithmetic. You can follow it without a solver or scheduler.

From the repository root, use [uv](https://docs.astral.sh/uv/), Python 3.12–3.14 and Bash on Linux or macOS. Choose a local disk and a fresh directory for each run.

```sh
uv sync --locked
```

<a id="add-a-parallel-stage"></a>

## Preview and run

The bundled `examples/local.yaml` has two square tasks and a final task that reads both files. Its root workflow runs serially. The group called `squares` runs its children in parallel.

```text
demo                      serial
├── squares               parallel
│   ├── left              2 × 2 → 4
│   └── right             3 × 3 → 9
└── total                 4 + 9 → 13
```

Preview the resolved paths and shell scripts, then run up to the end of the parallel group.

```sh
uv run common-workflows conduct examples/local.yaml --dry-run
uv run common-workflows conduct examples/local.yaml --directory demo --stop-after demo/squares
uv run common-workflows viz demo
cat demo/work/demo/squares/left/square.txt
cat demo/work/demo/squares/right/square.txt
```

The two files contain `4` and `9`. The run is `paused` and `demo/total` is still `waiting`. The first `demo` in each file path is the run directory you chose. The second is the name of the root workflow. The address `demo/squares` stays the same if you change the run directory.

## Finish and inspect the result

```sh
uv run common-workflows resume demo
cat demo/work/demo/total/answer.txt
uv run common-workflows viz demo --timeline
```

Look for `13` in the answer file. In the timeline, both square tasks should succeed before `total` starts. Their own completion order can vary.

<a id="start-with-python"></a><a id="change-one-case"></a>

Next, [run a task from Python](examples/first-python.md), [build a nested workflow](examples/cookbook/nested.md) or [layer settings over the YAML example](examples/yaml.md#change-one-task).
