# Attempt history and selective retries

On 2026-12-20 the local Bash and simulated Slurm tests exercised the
[retry policy](../docs/guides/recovery.md#retry-a-failed-task).
Each retry keeps the occurrence address and gets a new attempt ID, workspace
and receipt directory. An operator can inspect the previous commands, exit
status and checkpoint checks after a later attempt succeeds.

The local tests cover legacy reads and migration, manual retry, automatic
limits and recovery across a workspace rename. They also check
that checkpoint selection takes all files from one verified attempt and that
resume and fork validate the effective inputs.

The simulated Slurm tests run generated Bash scripts with fake scheduler
commands. Only the failed array element received a new job. The original
index map stayed unchanged and a stale receipt did not release the reduction.
Repeated reconciliation ran the reduction once. Cancellation stopped retries.
A lost submission acknowledgement stayed unresolved.

A fresh installation of the wheel created the `attempts_4` schema and ran
[the retry example](../examples/retry.yaml). The solver exited 75, restored
its checkpoint and produced 42 on attempt two.

The locked Nox matrix passed with GNU timeout 9.12. Python 3.12 and 3.13
each passed 511 tests and skipped the two Python 3.14 template string tests.
Python 3.14 passed all 513 tests. Ruff, mypy and the strict MkDocs build passed.

Real-site testing and scheduler requeue remain in the [delivery plan](../PLAN.md).

## Concurrent recovery and cancellation

A manual request now admits the selected task when a parallel peer has
also failed under `failure: stop`. The first repair can succeed while the
run remains failed. Repairing the remaining peer releases the reduction
once. The runner refuses to reopen a skipped branch that already staged
work or contains an earlier retry. Fork from the enclosing group in that
case. Two competing requests for the same failed attempt cannot both win.

The saved transition out of `retrying` tells inspection when the previous
workspace was moved. Cancelling during a delay keeps the failed attempt's
working files at their original path. A cancelled replacement that never
staged work has no files. Both `attempts()` and `diagnose --attempt` use
the saved history, without probing the shared filesystem.

Recovery uses local advisory locks for individual attempts and Slurm batch
tokens. A second launcher skips an active worker. Before applying a decision,
it checks the current attempt and state again. A delayed callback, scheduler
query or operator confirmation cannot update a replacement attempt. A lost
submission acknowledgement still requires investigation. The runner leaves
that submission unresolved and does not submit a replacement.

### Verification

- The locked Nox matrix passed on Python 3.12–3.14. After extending delayed
  cancellation to the shared workflow suite, all 132 focused checks passed
  on each version. Ruff, ty and the strict MkDocs build passed.
- Local tests attempted recovery during a live workspace move and
  verification, raced manual operators and replayed a stale callback and
  operator confirmation. Cancellation was checked before and after claiming
  the workspace move.
- Simulated Slurm tests held back submission acknowledgements for a single
  job and an array and delivered scheduler responses after a replacement.
- The disposable Docker cluster ran Slurm 24.11.5 on `cwtest`, account
  `ci`, partition `local`. All 30 initial scenarios passed. A second
  container passed the four focused scenarios, including the new delayed
  cancellation case, parallel manual retries, interrupted verification
  and running cancellation. The delayed test cancels at the saved retry
  state so it does not depend on controller timing.
- A fresh wheel created the `attempts_4` schema. The example solver exited
  75, then succeeded from its checkpoint on the second attempt.

No site scheduler was contacted. Real-site acceptance remains open.
