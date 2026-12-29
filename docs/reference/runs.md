# Run operations

## Run and inspect

`conduct` waits for local actions. A Slurm handoff returns a running handle while the scheduler owns the submitted work. A failed command can return a `Run` with status `failed`. Check the status before reading results. Invalid definitions raise validation errors, and using an existing run directory raises `FileExistsError`.

::: common_workflows.conduct

::: common_workflows.Run

`inspect_run(directory)` returns a dictionary with run metadata, a `steps` mapping keyed by full address and an ordered `events` list. Each step includes its state, attempt ID, exit code and diagnostic detail. Use the attempt ID to find logs under `attempts/`.

Runs with iterators also include an [`iterations` list](../concepts/iteration.md#run-and-inspect-the-search)
ordered by parent address and evaluation number. Each row includes
`attempt_count`, `decision`, a human-readable `summary` and
`selected_evaluation`. The same list appears in `viz DIRECTORY --json`.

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
on the submission host. See [diagnose](cli/inspect.md#diagnose) for export scope.

::: common_workflows.diagnose

::: common_workflows.export_diagnostics

## Control a run

Use `resume` for a paused run, `cancel` to request termination and `reconcile` to inspect interrupted work. The latter returns a list of messages and defaults to a preview. To retry a failed task in the same run, use `retry`. To fork a new run, use `conduct` with `prior` and `start_at`. See [restart and recovery](../guides/recovery.md).

::: common_workflows.resume

::: common_workflows.cancel

For a [lost Slurm acknowledgement](../guides/recovery.md#recover-a-lost-slurm-acknowledgement),
preview with `reconcile(directory, adopt_batch=token)`. After reviewing a
unique match, call
`reconcile(directory, adopt_batch=token, job_id="8123", apply=True)`
with the actual allocation ID. Use `reconcile(directory, apply=True)`
separately to settle attempts and advance the run.

::: common_workflows.reconcile
