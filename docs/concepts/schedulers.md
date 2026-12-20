# Schedulers

A scheduler profile selects how a task executes. The nearest explicit profile
is inherited by descendants. Local tasks use Bash; Slurm tasks use the
experimental Slurm adapter.

![Local execution and Slurm submission return evidence to mediation](../diagrams/scheduler.svg)

In a mixed Slurm workflow, explicitly select a Bash profile for tasks that
should run on the submission host. A wallclock applies to each task using
the profile. It does not set a deadline for the entire workflow.

Slurm submission acknowledges acceptance. Success requires terminal scheduler
evidence, a zero exit receipt and passing output checks. Missing evidence
leaves the attempt unresolved. Compatible ready siblings of one parallel
parent can share an array with a frozen index map.

The [Slurm pilot guide](../guides/slurm.md) covers the directory layout,
resource settings and reconciliation. Live cluster acceptance remains open.
