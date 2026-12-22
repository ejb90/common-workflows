# Execution policies

The mediator records a result, evaluates the parent and releases eligible
work. It repeats this up the tree when a group settles. Decisions are
committed before external work is dispatched.

![A result is recorded before policy evaluation releases successors](../diagrams/mediation.svg)

## What triggers a decision?

Local Bash tasks invoke the mediator when they exit. For Slurm, the default
is to run `reconcile --apply` on the submission host. With
[automatic mediation](../guides/slurm.md#automatic-mediation), each job or
array element sends a notification after writing its exit receipt.

Slurm can still show the job as running when the notification arrives.
The submission host checks again for a bounded period after the job exits.
Only a terminal success, a zero exit receipt and verified outputs establish
success. A missing notification or delayed accounting can leave work pending.
Manual reconciliation uses the same checks and can recover the run.

## Decide what happens after failure

The `failure` policy controls admission. The `success` rule counts successful
direct children after the group settles.

| Goal | `failure` | `success` | If one of three children fails |
| --- | --- | --- | --- |
| Stop on first failure | `stop` | `all` | Skip unstarted siblings, drain active work and fail |
| Collect every result and require all | `continue` | `all` | Run remaining children and fail |
| Require one usable result | `continue` | `one` | Pass if another child succeeds |
| Record optional work | `continue` | `none` | Allow the group to pass |

The `one` rule waits for other children. Pair `one` and `none` with
`continue`. With `stop`, a failure always fails the group. A group's own
staging or output checks can fail it regardless of the threshold. Its
parent applies its policy to the resulting outcome.

A successful root can contain failed tasks. Inspect individual states with
`inspect_run(run.directory)["steps"]`. Cancellation overrides success rules.
