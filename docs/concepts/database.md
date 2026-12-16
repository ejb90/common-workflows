# Database access

SQLite stores the run snapshot, occurrences, attempts, claims and event
history. The submission host owns the database on a local filesystem.
The shared directory for Slurm holds scripts, logs, outputs and receipts.

![Local SQLite and shared files connect through the submission host](../diagrams/database.svg)

## Access and transactions

`store.py` owns database access and transactions. The mediator records state
changes and claims under short write transactions. Scheduler commands,
process execution and file scans happen outside those transactions. Duplicate
events cannot release the same successor twice.

For local runs, workers report results through the local mediator. For Slurm,
compute nodes write per-attempt receipts to the shared directory. Run
`reconcile` on the submission host to read scheduler evidence and receipts,
verify outputs and advance the run. Use `--apply` to apply decisions.

Keep SQLite and its WAL files on the submission host. Compute nodes need the
same absolute shared path but do not need database access. PostgreSQL and
multi-host database writers are deferred.

See [recovery](../guides/recovery.md) for inspection and repair.
