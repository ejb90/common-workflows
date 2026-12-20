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
