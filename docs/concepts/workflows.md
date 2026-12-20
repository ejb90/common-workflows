# Workflows

A `Workflow` groups tasks and other workflows. A serial group releases its
children in order. A parallel group makes independent children eligible
together, subject to its `max_parallel` limit.

![A serial study contains two parallel cases followed by a report](../diagrams/workflow.svg)

In this example each case is serial. The coarse solve can start while the
fine mesh is still running. The report waits for the whole cases group.
See [mediation](mediation.md) for failure and success rules.

## Definitions and occurrences

One Python object or YAML definition can appear in several places. Each
placement receives its own occurrence and address. Keys must be unique
among siblings. A key defaults to the name and must be a single printable
path component other than `.` or `..`.

| Term | Example | Meaning |
| --- | --- | --- |
| Definition | `solve` | Reusable commands and file declarations |
| Occurrence | Fine case solve | One placement of the definition |
| Key | `fine` | Identifier among siblings |
| Address | `study/cases/fine/solve` | Keys from the root to the occurrence |
| Path | `solver-files` | Working directory relative to the parent |

Use explicit keys when names repeat. Keep keys stable for producer references
and restart boundaries. `resolve(workflow)` validates the tree and returns
occurrences with paths relative to the run's `work/` directory.
The static tree supports up to 10,000 occurrences and 32 levels, including
the root. Dynamic expansion is planned separately.

See [nested workflows](../examples/cookbook/nested.md) and
[parallel tasks](../examples/cookbook/parallel.md).
