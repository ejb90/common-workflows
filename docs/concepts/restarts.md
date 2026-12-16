# Runs and restarts

A run stores a resolved specification and its execution evidence. A pause
stops admission at a boundary and retains pending work for resume.
Each occurrence has one attempt per run.

![A fork creates a new run with validated artifacts from a prior run](../diagrams/restart.svg)

A fork selects a step in a prior run and creates a new run with provenance.
The runner validates reusable prerequisites and copies their declared
artifacts into the new run. Changed inputs or missing outputs can prevent
reuse. The original run remains available for inspection.

Moving or archiving a simulation between runs is planned. Current forks
depend on the original evidence and artifacts remaining available at their
recorded locations. See [restart and recovery](../guides/recovery.md) for
current commands.
