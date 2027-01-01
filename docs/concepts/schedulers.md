# Schedulers

A scheduler profile selects how a task executes. The nearest explicit profile
is inherited by descendants. Local tasks use Bash; Slurm tasks use the
Slurm backend.

![Local execution and Slurm submission return evidence to mediation](../diagrams/scheduler.svg)

In a mixed Slurm workflow, explicitly select a Bash profile for tasks that
should run on the submission host. A wallclock applies to each task using
the profile. It does not set a deadline for the entire workflow.

Slurm submission acknowledges acceptance. Success requires terminal scheduler
evidence, a zero exit receipt and passing output checks. Missing evidence
leaves the attempt unresolved. Compatible ready siblings of one parallel
parent can share an array with a frozen index map.

The [Slurm guide](../guides/slurm.md) covers the directory layout,
resource settings and reconciliation. Validate site-specific behaviour on
the target cluster before use.

## Arrays

The scheduler profile can enable arrays with `array=True`, set a maximum
array size and limit concurrent elements. The runner groups only eligible
siblings under one parallel parent when their resolved profiles match.
Grouping reduces scheduler submissions. It does not change the task tree.

Before submission, the runner writes an index map from each array index to
one task attempt. That map stays fixed through completion and retry. A
successful task still requires terminal scheduler evidence, its own zero exit
receipt and passing output checks.

The [array example](../examples/cookbook/slurm/arrays.md) resolves a workflow
and shows an offline YAML and Python preview. The [Slurm guide](../guides/slurm.md)
covers submissions and reconciliation.
