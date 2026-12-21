# Runs and restarts

A run stores a resolved specification and its execution evidence. A pause
stops admission at a boundary and retains pending work for resume.
A [retry](../guides/recovery.md#retry-a-failed-task) keeps the run and task
address and starts a new attempt with its own workspace.

![A fork creates a new run with validated artifacts from a prior run](../diagrams/restart.svg)

A fork selects a step in a prior run and creates a new run with provenance.
The runner validates reusable prerequisites and copies their declared
artifacts into the new run. Changed inputs or missing outputs can prevent
reuse. The original run remains available for inspection.

Use a fork when you still have the run directory and need to reuse the
same prerequisites. To start a separate workflow with a saved checkpoint,
[publish a result and restart by ID](../examples/cookbook/runs/results.md).
The new workflow can have a different structure and can start without
access to the producer's run directory.

## Simulation results

See [Published results](results.md) for storing verified files and reusing them
in later runs.

- <a id="choose-what-to-publish"></a>[Choose what to publish](results.md#choose-what-to-publish)
- <a id="select-what-to-restore"></a>[Select what to restore](results.md#select-what-to-restore)
- <a id="publication-and-recovery"></a>[Publication and recovery](results.md#publication-and-recovery)
