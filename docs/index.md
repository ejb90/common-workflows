# common-workflows

Define Bash workflows in Python or YAML. Run tasks in order, run independent cases in parallel, and collect their outputs. Each run keeps its working files, logs, and execution history so you can inspect failures and recover work.

[Get started](quickstart.md){ .md-button .md-button--primary }
[Browse examples](examples/cookbook.md){ .md-button }

## Where workflows run

The local launcher runs Bash processes on Linux or macOS and records execution in SQLite on local disk. Keep the launcher running until the workflow finishes or pauses. If it stops unexpectedly, use the [recovery guide](guides/recovery.md) to see what completed.

The [Slurm backend](guides/slurm.md) supports production workflows with jobs and arrays submitted from one host. Compute nodes exchange files through shared storage. Simulated and isolated single-node Slurm tests cover the backend; validate shared storage, accounting and site policies on your target cluster before using it there.

Run trusted specifications. Workflow commands execute with your permissions.
