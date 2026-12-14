# Workflow concepts

## Build a tree of steps

A `Task` runs a list of commands in one Bash session. A `Workflow` groups
tasks and other workflows. Both are steps, so a parent can wait for an
entire group just as it waits for one task.

Suppose two independent cases each need a mesh before a solver can run.
A report needs both solver results. Choose the mode at the point where
the work splits.

```text
study                  serial
├── cases              parallel
│   ├── coarse         serial
│   │   ├── mesh
│   │   └── solve
│   └── fine           serial
│       ├── mesh
│       └── solve
└── report
```

The coarse solve can start while the fine mesh is still running.
The report waits for the whole `cases` group. Moving the meshes into
one parallel group and the solves into a second one would make both
solves wait for the slower mesh.

## Identify a step

| Term | Meaning | Example |
| --- | --- | --- |
| Definition | A reusable Python object or YAML template | The commands for `solve` |
| Occurrence | One placement of a definition in the tree | The solve in the fine case |
| Key | A step's unique identifier among its siblings, defaulting to its name | `fine` |
| Address | The sequence of keys from the root, separated by slashes | `study/cases/fine/solve` |
| Path | The working directory relative to the parent, defaulting to the key | `solver-files` |
| Attempt | A run-specific record of execution for one occurrence | The ID used to find its scripts and logs |

Give siblings explicit keys when their display names repeat. A key must be
a single printable path component, excluding blank strings, `.` and `..`.
Keep keys stable when changing labels or directories. Use full addresses
for producer references and restart boundaries.

Call `resolve()` to validate the tree and inspect its occurrences before
running any commands. The returned mapping visits each parent before its
children. Its paths include the ancestors' directories, relative to the
run's `work/` directory.

```python
from pathlib import Path

from common_workflows import Task, Workflow, resolve

mesh = Task(name="mesh", commands=["echo ready > grid"])
solve = Task(name="solve", path=Path("solver-files"), commands=["echo solving"])
cases = Workflow(
    name="cases",
    mode="parallel",
    tasks=[Workflow(name="case", key=key, tasks=[mesh, solve]) for key in ("coarse", "fine")],
)
report = Task(name="report", commands=["echo complete"])
study = Workflow(name="study", tasks=[cases, report])

steps = resolve(study)
fine = steps["study/cases/fine/solve"]
assert fine.path == Path("study/cases/fine/solver-files")
assert fine is not steps["study/cases/coarse/solve"]
assert solve.path == Path("solver-files")
assert len(steps) == 9
```

Pass the original workflow to `conduct()`. The launcher saves a snapshot,
assigns IDs and creates a new run directory. Each occurrence has one attempt
per run. A fork creates a separate run with its own IDs.

## Pass files between stages

Ordering alone leaves each task in its own directory. Declare an `Output`
on the producer and an `Input` on the consumer to stage a file. The
producer's address must identify an earlier branch of a serial group.
A producer and consumer in different branches of a parallel group can
race, even when a worker limit happens to make them run in order.

Workflow inputs are staged before children start. A workflow can check a
child's result by declaring an output relative to its own directory.
For a complete example, see [collect results from parallel tasks](examples/cookbook/join.md).

## Choose the limits

| Setting | Scope | Default |
| --- | --- | --- |
| `mode="serial"` | One direct child at a time, in list order | Serial |
| `max_parallel` | Active direct children of a parallel group, including nested workflows | All eligible children |
| `conduct(..., jobs=4)` | Workers shared by staging, Bash execution and output checks across the run | 4 |
| `BashScheduler(wallclock=60)` | Time allowed for each Bash task using this profile, in seconds | No timeout |

A nested workflow occupies one slot in its parent while its own children
can use several workers. Set `jobs` to bound work across all groups. Neither
limit controls threads or subprocesses started inside a command.

The nearest explicit scheduler supplies the whole profile. Without one,
a task uses local Bash in a local workflow. In a [Slurm workflow](guides/slurm.md), local tasks must explicitly select or inherit a Bash profile. A wallclock on a parent supplies a separate timeout
to each inheriting task. It does not impose a deadline on the group.

The static tree can contain up to **10,000 occurrences** and **32 levels**,
including the root. Each reuse counts towards the total. Every workflow
needs at least one child and every task needs at least one command.

## Decide what happens after failure

The `failure` policy controls which children can still start. The
`success` rule counts successful **direct children** once the group has
settled. In the study above, the root counts two children, `cases` and
`report`.

| Goal | `failure` | `success` | If one of three children fails |
| --- | --- | --- | --- |
| Stop on the first failure (default) | `stop` | `all` | Skip unstarted siblings, let running work finish and fail the group |
| Collect every result and require all | `continue` | `all` | Run the remaining children and fail the group |
| Require at least one usable result | `continue` | `one` | Pass if either other child succeeds |
| Record optional work | `continue` | `none` | Allow the group to pass even if every child fails |

The `one` rule still waits for the other children. Pair `one` and `none`
with `continue`. With `stop`, a failed child always fails its group.
A group's own staging or output checks can also fail it, regardless of
the threshold. A parent applies its policy to the resulting group outcome.

A successful root can therefore contain failed tasks. Inspect their
individual states with `inspect_run(run.directory)["steps"]`. Cancellation
overrides the success rules. A pause preserves pending work for a later
resume.

Continue with the [quickstart](quickstart.md) or the [examples](examples/cookbook.md).
