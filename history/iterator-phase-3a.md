# Iterator previews and saved decisions

The [iteration guide](../docs/concepts/iteration.md#preview-the-search)
covers compact and JSON previews. The preview places the first candidate
in memory to resolve scheduler inheritance and count tasks in the body.
Multiplying by the evaluation budget gives an upper bound before retries.
Subsequent proposals depend on measurements, so the preview leaves them
unknown.

Inspection derives the new fields from existing SQLite records. The runner
reserves attempt IDs when it expands a body, even for tasks that never start.
Counting distinct task attempts that reached staging includes retries and
staging failures while excluding untouched reservations. The decision
summary uses the saved interval or termination reason. Only convergence
selects an evaluation, which can precede the final sample.

## Verification

- Reopened a run of `examples/iterator.yaml` created before the inspection
  changes. The Python report matched `viz --json`. Removing the three
  additive fields reproduced the original report. Each evaluation had
  three task attempts and the fourth selected the solution at x = 3.
- Both previews left the requested run directory absent. The compact
  preview reported the initial x = 0 and at most 12 task executions.
- Iterator execution remains local. Scheduler inheritance checks for
  Slurm bodies belong to the dispatch phase.
- Python and YAML previews and histories matched for bisection and
  golden-section minimisation, including a retried task and an earlier
  winning sample. The focused checks passed on Python 3.12–3.14.
- The locked Nox matrix initially had two failures per interpreter.
  The guide now creates its own example run. The existing CLI colour
  test required `TERM=xterm-256color` in place of `dumb`. Both tests
  passed on all three versions in targeted reruns. Python 3.12 and
  3.13 each had two skips. Ruff, ty and strict MkDocs passed.
