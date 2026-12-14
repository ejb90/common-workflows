# Quickstart

Run two calculations in parallel, pause to examine their outputs, then add the results. The example uses only Bash arithmetic. You can follow it without a solver or scheduler.

From the repository root, use [uv](https://docs.astral.sh/uv/), Python 3.12–3.14 and Bash on Linux or macOS. Choose a local disk and a fresh directory for each run.

```sh
uv sync --locked
```

## Start with Python

Save this as `first.py` and run `uv run python first.py`. It creates a task, tells the launcher which output to check and reads the result from the run's working directory.

```python
from pathlib import Path

from common_workflows import Output, Task, Workflow, conduct

square = Task(
    name="square",
    commands=["x=3", 'echo "$((x * x))" > square.txt'],
    outputs=[Output(path=Path("square.txt"), min_size=1)],
)
run = conduct(Workflow(name="first", tasks=[square]))
print(run.status, run.directory)
assert run.status == "succeeded"

answer = run.directory / "work/first/square/square.txt"
print(answer.read_text().strip())
assert answer.read_text().strip() == "9"
```

Both commands run in the same Bash session, so the second can use `x`. With no directory argument, `conduct` chooses a unique path under `.common-workflows/`. The output check confirms that the file has content. The Python assertion checks the numerical result.

## Add a parallel stage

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

## Change one case

The overlay replaces the commands for `right` so it squares 4. Run the two files together in a fresh directory.

```sh
uv run common-workflows conduct examples/local.yaml examples/override.yaml --directory changed
cat changed/work/demo/total/answer.txt
```

The new answer is `20`. The original run still contains `13`. Read the [YAML files side by side](examples/yaml.md), [build a nested workflow in Python](examples/cookbook.md) or [reuse completed work](guides/recovery.md).
