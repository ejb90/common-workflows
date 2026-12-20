# Parameterisation

A `Parametrisation` expands one task template into a fixed list of tasks.
Each choice gets its own stable child key, workspace and attempt history.
Scalar choices can be exported to Bash variables. Keyed records can also bind
values into task fields such as input paths, output paths and scheduler
resources.

Use this when you already know the cases and want an explicit list. It does
not generate every combination across several axes. For that, use a
[parameter space](parameter-spaces.md).

See [expand a task with parameters](../reference/index.md#expand-a-task-with-parameters)
for field bindings and [the worked example](../examples/cookbook/grid.md).
