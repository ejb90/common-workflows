# Mediation and policies

The mediator records a result, evaluates the parent and releases eligible
work. It repeats this up the tree when a group settles. Decisions are
committed before external work is dispatched.

![A result is recorded before policy evaluation releases successors](../diagrams/mediation.svg)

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
