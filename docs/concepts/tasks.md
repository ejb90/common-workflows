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
can allow additional attempts at the same task address. The runner records
command exit evidence separately from output verification. A zero exit can
still produce a failed task if a required output is missing.

## Bind command inputs to an attempt

YAML can capture a named environment value on the submission host for each
attempt. Declare it as `{$env: NAME, bind: attempt}` under `cfg` and reference
it directly from a Bash command. The runner claims the attempt, captures the
value, and saves its exact rendered task before staging or execution. A retry
captures a new value. A delayed callback, mediation or recovery uses the
saved value. See the [configuration example](../examples/yaml.md#bind-a-command-value-per-attempt)
for syntax, dry-run markers and field restrictions.

Commands may change across attempts under this contract. The task address,
dependencies, scheduler profile, work path and output contract are fixed for
the run. This keeps each attempt attributable to the same task definition.

The nearest scheduler profile supplies execution settings. A wallclock
on a profile limits each task using it. See [schedulers](schedulers.md) and
[reusable tasks and timeouts](../examples/cookbook/reuse.md).

Tasks can attach one or more [archive profiles](archives.md) to preserve verified outputs.
