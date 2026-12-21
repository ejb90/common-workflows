# Tasks and attempts

A `Task` is an executable leaf. Its commands run in one Bash session, so
shell variables and directory changes carry across commands. Inputs are
staged before execution and outputs are checked after a successful exit.

![Task staging, execution, receipt and verification](../diagrams/task.svg)

By default the working directory follows the task key under its parent.
Set `path` to a relative path to choose a different directory. Paths within
one workflow must be disjoint. Sharing another task's directory is currently
unsupported and is tracked in the plan.

An attempt is one execution of a task within a run. By default the runner
tries a task once. A [retry policy](../guides/recovery.md#retry-a-failed-task)
can allow additional attempts at the same task address. The runner records command exit
evidence separately from output verification. A zero exit can still produce
a failed task if a required output is missing.

The nearest scheduler profile supplies execution settings. A wallclock
on a profile limits each task using it. See [schedulers](schedulers.md) and
[reusable tasks and timeouts](../examples/cookbook/reuse.md).

Tasks can attach one or more [archive profiles](archives.md) to preserve verified outputs.
