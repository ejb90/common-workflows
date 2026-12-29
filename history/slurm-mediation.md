# End-of-job Slurm mediation

[Automatic mediation](../docs/guides/slurm.md#automatic-mediation) is opt-in
on the root workflow. Existing runs and workflows without a transport keep
manual reconciliation. No database migration is required. The snapshot
records the submission hostname and local concurrency setting for new
mediated runs.

## Handoff and locking

The compute wrapper writes its atomic exit receipt, then sends one versioned
JSON notification through the configured command. The wrapper retains the
payload exit status if the transport fails or times out. No database or
scheduler credentials belong in the notification. The transport must reach
the original submission host under the same trusted user account.

The exit handler runs while Slurm can still report the job as running.
Waiting for terminal state in that handler would hold the job open.
The receiver validates run identity, host, attempt and receipt, writes a
local notice and returns. One detached worker polls for a bounded period,
using the normal scheduler, receipt and output checks. It honours the original
local job limit. In a mixed workflow, polling continues while verification,
local tasks and delayed retries run. The worker can record terminal evidence
from Slurm during that work. One path in the same process handles staging,
verification and dispatch under the existing claim and admission rules. A
notice gets a final scheduler check before expiry. The worker exits when
notice processing and the work it started are both complete.

The short inbox lock serialises enqueue and shutdown. A separate exclusive
file lock passes to the worker through an inherited file descriptor.
Simultaneous callbacks join the same worker. Neither lock is a database
transaction. SQLite stays local, and normal committed claims prevent a
manual reconciliation from duplicating an automatic submission.

A future daemon can receive the same notice and invoke the same
`mediation.advance` operation. Notification delivery never establishes
success. If no callback arrives, accounting lags beyond the window, or a
worker is killed, use `reconcile --apply`. Ambiguous submissions remain
unresolved.

## Verification

- The full suite passed on Python 3.12 and 3.13 (676 passed, two skipped
  each) and 3.14 (678 passed). All 22 mediation tests passed on each
  version in a separate run after the final concurrency and mount checks.
- Simulated Slurm clients ran the generated Bash wrappers. Concurrent array
  completions shared one polling process and released one reduction. Tests
  covered receipt ordering, delayed evidence, callback timeout and failure,
  retries, cancellation, node failure, stale attempts and lost acknowledgements.
- A fresh offline wheel passed all 22 mediation tests and a database revision
  check. Ruff, ty and strict MkDocs passed.
- The tests used a local command transport. No live Slurm submission or SSH
  connection was made. Site acceptance remains in [PLAN.md](../PLAN.md#automatic-slurm-mediation).
- The mixed-workflow regression holds a local task open until the worker
  records terminal evidence for another Slurm job. It then releases the local
  task and checks that callbacks advance the run, submit the successor once
  and release the worker lease. It reproduced the stall before the fix. All
  23 mediation tests passed on Python 3.12, 3.13 and 3.14.
