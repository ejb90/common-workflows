# Iteration

An `Iterator` defines a bounded search around a task or workflow. Its strategy
selects a candidate, and the body reads that candidate from a JSON file.
After the body succeeds, the strategy uses a measurement from a declared output
to decide whether to propose another candidate.

Each iterator admits one evaluation at a time. Separate iterators can run in
parallel under the surrounding workflow's admission limits. Body tasks inherit
the iterator's scheduler unless a nested workflow or task overrides it.
See [minimise a response with Slurm](../examples/cookbook/slurm/iteration.md)
for a scheduled solver with local analysis.

## Define a target search

This example searches for a nonnegative `x` whose squared response is 9.
The mesh produces a scale of 1, the code uses the staged candidate and mesh,
and the analysis writes the measurement. Each producer reference is relative
to the body.

=== "Python"

    ```python
    from pathlib import Path

    from common_workflows import (
        Bisection,
        Input,
        Iterator,
        IteratorInput,
        Observation,
        Output,
        Task,
        Workflow,
    )

    body = Workflow(
        name="simulation",
        tasks=[
            Task(
                name="mesh",
                commands=["echo 1 > mesh.txt"],
                outputs=[Output(path=Path("mesh.txt"))],
            ),
            Task(
                name="code",
                inputs=[
                    IteratorInput(from_iterator="candidate", destination=Path("candidate.json")),
                    Input(producer="mesh", source=Path("mesh.txt")),
                ],
                commands=[
                    "python3 -c 'import json; "
                    "from pathlib import Path; "
                    'x = json.loads(Path("candidate.json").read_text())["parameters"]["x"]; '
                    'scale = float(Path("mesh.txt").read_text()); '
                    'Path("response.txt").write_text(str(scale * x * x))\''
                ],
                outputs=[Output(path=Path("response.txt"))],
            ),
            Task(
                name="analysis",
                inputs=[Input(producer="code", source=Path("response.txt"))],
                commands=[
                    "python3 -c 'import json; "
                    "from pathlib import Path; "
                    'response = float(Path("response.txt").read_text()); '
                    'Path("metrics.json").write_text(json.dumps(dict(version=1, measurements=dict(response=response))))\''
                ],
                outputs=[Output(path=Path("metrics.json"))],
            ),
        ],
    )

    fit = Iterator(
        name="fit",
        body=body,
        observation=Observation(
            producer="analysis",
            source=Path("metrics.json"),
            measurement="response",
        ),
        strategy=Bisection(parameter="x", lower=0, upper=4, target=9, atol=1e-6),
        max_evaluations=4,
        final_files={Path("best.txt"): Input(producer="code", source=Path("response.txt"))},
    )
    workflow = Workflow(name="study", tasks=[fit])
    ```

=== "YAML"

    ```yaml
    tasks:
      mesh:
        commands: ["echo 1 > mesh.txt"]
        outputs: [{path: mesh.txt}]
      code:
        inputs:
          - {from_iterator: candidate, destination: candidate.json}
          - {producer: mesh, source: mesh.txt}
        commands:
          - >-
            python3 -c 'import json;
            from pathlib import Path;
            x = json.loads(Path("candidate.json").read_text())["parameters"]["x"];
            scale = float(Path("mesh.txt").read_text());
            Path("response.txt").write_text(str(scale * x * x))'
        outputs: [{path: response.txt}]
      analysis:
        inputs: [{producer: code, source: response.txt}]
        commands:
          - >-
            python3 -c 'import json;
            from pathlib import Path;
            response = float(Path("response.txt").read_text());
            Path("metrics.json").write_text(json.dumps(dict(version=1, measurements=dict(response=response))))'
        outputs: [{path: metrics.json}]
    workflows:
      simulation:
        tasks: [mesh, code, analysis]
    iterators:
      fit:
        body: simulation
        observation: {producer: analysis, source: metrics.json, measurement: response}
        strategy: {method: bisection, parameter: x, lower: 0, upper: 4, target: 9, atol: 0.000001}
        max_evaluations: 4
        final_files:
          best.txt: {producer: code, source: response.txt}
    workflow:
      name: study
      tasks: [fit]
    ```

The body can also be a single `Task`. An iterator requires a positive
`max_evaluations`. Endpoints count against the budget. A body cannot contain
another iterator. Define the iterator inside a root workflow. The body can
use tasks and groups with body-relative producers. It cannot define
a database, result store, result publication, result restart or archive-from
task. The runner checks that the maximum number of evaluations fits the
workflow size and depth limits before creating a run.

Keep configuration fixed and pass candidates through
`IteratorInput`, which reserves a private destination in each requesting task.

## Preview the search

From the repository root, check the first candidate and the maximum work
before creating a run. The preview runs no body commands and contacts no
scheduler.

```sh
uv run --locked common-workflows conduct examples/iterator.yaml --dry-run --compact
uv run --locked common-workflows conduct examples/iterator.yaml --dry-run
```

The compact preview starts at `x = 0`. Each evaluation has three tasks.
With four evaluations available, the search can run up to 12 tasks before
retries. It can stop sooner if a measurement meets the tolerance.

In the full JSON, look up `iterators["study/fit"]`. Compare the `body`
template with `task_schedulers` to see the effective scheduler for each
task. Check `strategy` for the bounds, target and tolerance, `observation`
for the measurement to read, and `outputs` and `final_files` for what the
iterator will publish. Only `first_candidate` is known in advance.
`future_candidates` is `null` because later proposals depend on measurements.

## Run and inspect the search

Use `conduct(workflow, directory=Path("runs/study"))` in Python or run the
bundled YAML example below. Choose a fresh directory for each run.

```sh
uv run --locked common-workflows conduct examples/iterator.yaml --directory runs/study
uv run --locked common-workflows viz runs/study --json
cat runs/study/work/study/fit/solution.json
```

The JSON report and `inspect_run` expose the same `iterations` list, ordered
by parent address and evaluation number. To run the bundled example and print its
decisions entirely in Python, use a fresh directory.

```python
from pathlib import Path

from common_workflows import conduct, inspect_run, load_spec

workflow, _ = load_spec(Path("examples/iterator.yaml"))
run = conduct(workflow, directory=Path("runs/python-study"))
for row in inspect_run(run.directory)["iterations"]:
    if row["parent"] == "study/fit":
        print(row["evaluation"], row["candidate"]["parameters"], row["summary"])
```

| Evaluation | x | Response | Task attempts | Decision | Selected evaluation |
| --- | --- | --- | --- | --- | --- |
| 1 | 0 | 0 | 3 | `continue` | — |
| 2 | 4 | 16 | 3 | `continue` | — |
| 3 | 2 | 4 | 3 | `continue` | — |
| 4 | 3 | 9 | 3 | `converged` | 4 |

Use `summary` for display and `decision` for automation. The decision can be
`pending`, `continue`, `converged`, `failed`, `skipped` or `cancelled`.
Only a converged row sets `selected_evaluation` to the winning evaluation
number. It can point to an earlier row in a minimisation.

`attempt_count` counts task attempts that reached staging, including retries
and staging failures. For example, one retry of `code` raises the count
from three to four for that candidate and consumes no additional evaluation.
Each evaluation has its own address and workspace, such as
`study/fit/eval-000001/code`. A single-task body occupies the evaluation
address itself, such as `study/fit/eval-000001`.

A decision based on a valid observation includes the resulting search
state, producer address, producer attempt ID, SHA-256 digest and
`measurements`. A failed body supplies no measurement.

## Consume the selected result

On convergence, the iterator declares `solution.json` in its workspace.
It contains `version` set to `1`, the parent address, selected evaluation
number, parameters, all measurements, producer address and attempt ID.
The example writes it under `work/study/fit/`. The `final_files` mapping
also copies the selected producer's verified `response.txt` to `best.txt`
there and declares that file as an iterator output.

A later serial task can stage either file with
`Input(producer="study/fit", source=Path("best.txt"))` or
`Input(producer="study/fit", source=Path("solution.json"))`. The selected
evaluation can precede the last one. Equal scores select the earliest
evaluation. The runner verifies the published files before releasing a
downstream task.

## Failure, recovery and forks

A failed body or invalid observation fails the iterator without publishing a
solution. Exhausting `max_evaluations` before convergence also fails the
search with reason `exhausted`. Inspect the history to see the measurements
and reason. A successful command's evidence remains available if its
observation fails validation.

After an interruption, `reconcile(run.directory, apply=True)` advances
recoverable local work using the saved decisions. Completed evaluations are
not repeated. Inspect `reconcile(run.directory)` first to preview recovery.
Missing evidence can leave an attempt unresolved for operator review.

To fork, choose the iterator boundary with `start_at="study/fit"` and
`prior=run.directory`, or start at a later step to reuse a verified completed
iterator. Forks cannot start inside an evaluation. A fork leaves the original
run and its files unchanged.

## Candidate and observation files

A candidate file contains a version and a mapping of parameter names to
finite numbers. For example, the first candidate in the example is
`{"version":1,"parameters":{"x":0.0}}`. The body can render native solver
inputs from this file. Avoid inserting JSON directly into shell commands.

The observation names a body-relative producer, its declared output path and
one measurement. The output file uses the following format.

```json
{"version":1,"measurements":{"response":9}}
```

Measurement values must be finite numbers. The UTF-8 JSON file is limited to
1 MiB. Missing keys, duplicate keys, booleans, invalid JSON and changed files
fail validation. The observation reader checks the exact file bytes against
the recorded SHA-256 digest. A successful command alone does not establish a
valid observation.

Use `iterator.read_observation(directory, sha256)` with the producer's
workspace and recorded digest to read the selected measurement. Use
`iterator.stage_candidate(candidate, directory, step)` with the requesting task
and its workspace to stage the candidate file. Each requesting task receives
its own copy of the same candidate bytes.

## Make decisions manually

The following standalone example supplies a synthetic response to the
strategy. Candidates have one-based IDs and a `parameters` mapping. Each
`tell` returns the next state, including the history and best evaluated
candidate.

```python
from common_workflows import Bisection, Iterator, Observation, Output, SearchState, Task

iterator = Iterator(
    name="fit",
    body=Task(name="solve", commands=["true"], outputs=[Output(path="metrics.json")]),
    observation=Observation(producer="solve", source="metrics.json", measurement="response"),
    strategy=Bisection(parameter="x", lower=0, upper=4, target=9, atol=1e-6),
    max_evaluations=4,
)
state = SearchState()
values = []
while state.status == "running":
    candidate = iterator.ask(state)
    x = candidate.parameters["x"]
    values.append(x)
    state = iterator.tell(state, candidate, x * x)

assert values == [0, 4, 2, 3]
assert state.status == "converged"
assert state.best.candidate.parameters["x"] == 3
assert state.best.value == 9
```

Bisection requires a continuous response and a bracket around the target.
Either sign orientation is valid. It converges when the absolute response
residual is at most `atol`. An invalid bracket, lack of representable progress
or an exhausted budget produces a failed state with a reason. Convergence is
checked before exhaustion on the last evaluation.

## Minimise a response

`GoldenSection(parameter="x", lower=0, upper=4, atol=1e-4)` minimises a
unimodal objective on a finite interval. It evaluates the endpoints to include
boundary minima, reuses interior measurements and stops when the interval
width meets `atol`. The best evaluated candidate can precede the final
evaluation. Use its own files when inspecting the result.
