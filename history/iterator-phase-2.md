# Recoverable local iteration

[Local iteration](../docs/concepts/iteration.md) uses the ordinary Bash
worker, attempt claims and output verification. The frozen run definition
contains the body template. SQLite revision `iterations_5` records the
candidate and ordered addresses for each expansion. A unique index allows
one pending evaluation per iterator. Older static runs need no journal.

The first evaluation is created with the run. After its body succeeds, the
parent's verification claim covers reading the declared observation and
checking its digest outside the write transaction. The worker rechecks the
claim, cancellation and producer attempt, then commits the decision and any
new occurrences together. Other workers reconstruct the new steps from the
frozen template and committed candidates. A failed body supplies no sample.

Convergence closes expansion. A separate verification claim publishes the
selected files and `solution.json`, then verifies the parent outputs before
releasing downstream work. Replaying publication accepts existing files
only when their hashes match. An earlier evaluation may own the minimum.
Forks can restart at the iterator or reuse its verified parent outputs when
starting later. Generated evaluations are private to the original run.

## Verification

- Both documented definitions ran the mesh, code and analysis sequence.
  Bisection evaluated 0, 4, 2 and 3 and selected the response 9 at 3.
  Golden-section minimisation selected an earlier evaluation's file.
- Two recovery workers competed after interruption before decision commit.
  A second test interrupted publication after the convergence commit.
  Recovery completed without duplicate candidates. Tests also covered
  cancellation during assessment, a stale callback, independent parallel
  searches, checkpoint retry, changed outputs and boundary forks.
- The full locked Nox matrix passed 650 tests with two skips each on Python
  3.12 and 3.13 and all 652 on 3.14 with GNU timeout 9.12 available.
- An isolated wheel created `iterations_5` and ran the documented YAML
  workflow. Pause, resume, diagnostics and SQLite integrity checks passed.
  Iterator execution used local Bash only. No site scheduler was contacted.
- After the checkpoint and boundary changes, all 116 focused tests passed
  on each interpreter. The [bundled YAML example](../examples/iterator.yaml)
  ran through the CLI and `viz --json` reported three continuation decisions
  and convergence. Ruff, ty and strict MkDocs passed.
