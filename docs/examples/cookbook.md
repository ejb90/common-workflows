# Cookbook

Each example runs independently in a Python session after the
[quickstart](../quickstart.md). The examples use local Bash and small
text files. Calls to `conduct()` create fresh directories under
`.common-workflows/` in the current directory.

## Reuse a definition with different timeouts

A short test and a full run share a command. Inspect the effective
profile for each occurrence without launching it.

```python
from datetime import timedelta

from common_workflows import BashScheduler, Task, Workflow, resolve

solve = Task(name="solve", commands=["echo running"])
short = BashScheduler(name="test", wallclock=2.5)
normal = BashScheduler(name="normal", wallclock=timedelta(minutes=20))
study = Workflow(
    name="study",
    scheduler=normal,
    tasks=[
        Workflow(name="test", scheduler=short, tasks=[solve]),
        Workflow(name="full", tasks=[solve]),
    ],
)

steps = resolve(study)
assert steps["study/test/solve"].scheduler.wallclock == 3
assert steps["study/full/solve"].scheduler.wallclock == 1200
assert solve.scheduler is None
```

Positive fractional seconds round up. A profile also accepts strings
such as `"00:20:00"` or `"1-02:00:00"` for one day and two hours.

## Collect results from parallel tasks

Two samples report cell counts. Each writes the same filename in its own
directory. Copy both files into a later serial stage under distinct names
so that the total is independent of completion order.

```python
from pathlib import Path

from common_workflows import Input, Output, Task, Workflow, conduct

counts = {"left": 120, "right": 180}
samples = Workflow(
    name="samples",
    mode="parallel",
    max_parallel=2,
    tasks=[
        Task(
            name="count",
            key=key,
            commands=[f"echo {cells} > cells.txt"],
            outputs=[Output(path=Path("cells.txt"), min_size=1)],
        )
        for key, cells in counts.items()
    ],
)
total = Task(
    name="total",
    inputs=[
        Input(
            producer=f"study/samples/{key}",
            source=Path("cells.txt"),
            destination=Path(f"{key}.txt"),
        )
        for key in counts
    ],
    commands=[
        "read -r left < left.txt",
        "read -r right < right.txt",
        "echo $((left + right)) > total.txt",
    ],
    outputs=[Output(path=Path("total.txt"), min_size=1)],
)
study = Workflow(
    name="study",
    tasks=[samples, total],
    outputs=[Output(path=Path("total/total.txt"), contains="300")],
)

run = conduct(study, jobs=2)
assert run.status == "succeeded"
result = run.directory / "work/study/total/total.txt"
assert int(result.read_text()) == sum(counts.values())
```

The three commands in `total` share one Bash session. The outer workflow
checks the result in the child's directory after `total` finishes.

## Keep a usable result when another case fails

A diagnostic can use either of two cases. Let both run, require one
success and report which case failed. Read the individual task states
before choosing a file.

```python
from pathlib import Path

from common_workflows import Output, Task, Workflow, conduct, inspect_run

cases = Workflow(
    name="cases",
    mode="parallel",
    failure="continue",
    success="one",
    tasks=[
        Task(name="coarse", commands=["exit 7"]),
        Task(
            name="fine",
            commands=["echo 0.004 > residual"],
            outputs=[Output(path=Path("residual"), min_size=1)],
        ),
    ],
)
run = conduct(cases)
steps = inspect_run(run.directory)["steps"]
assert run.status == "succeeded"
assert steps["cases/coarse"]["state"] == "failed"
assert steps["cases/coarse"]["exit_code"] == 7

available = [
    address for address in ("cases/coarse", "cases/fine") if steps[address]["state"] == "succeeded"
]
assert available == ["cases/fine"]
result = run.directory / "work" / available[0] / "residual"
assert float(result.read_text()) == 0.004
```

A consumer that declares both producers as required inputs still needs
both to succeed. The group's success rule cannot make a failed producer's
file available.

## Stop when a command produces incomplete output

A solver may exit successfully after writing a partial log. Require a
completion marker before starting the next task.

```python
from pathlib import Path

from common_workflows import Output, Task, Workflow, conduct, inspect_run

solve = Task(
    name="solve",
    commands=["echo 'iteration 1' > solver.log"],
    outputs=[Output(path=Path("solver.log"), contains="converged")],
)
publish = Task(name="publish", commands=["echo published"])
run = conduct(Workflow(name="study", tasks=[solve, publish]))
steps = inspect_run(run.directory)["steps"]

assert run.status == "failed"
assert steps["study/solve"]["exit_code"] == 0
assert steps["study/solve"]["state"] == "failed"
assert steps["study/publish"]["state"] == "skipped"
print(steps["study/solve"]["detail"])
```

Use the [failure policy table](../concepts.md#decide-what-happens-after-failure)
to choose whether other independent cases should still run.
