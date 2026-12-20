# Database access

SQLite stores the run snapshot, occurrences, attempts, claims and event
history. The submission host owns the database on a local filesystem.
The shared directory for Slurm holds scripts, logs, outputs and receipts.

![Local SQLite and shared files connect through the submission host](../diagrams/database.svg)

## Choose a database location

Each run has its own database. By default it lives at `run.sqlite` in the
run directory. Set `database` on the root workflow to store it elsewhere.
All nested workflows and tasks share that database.

=== "Python"

    ```python
    from common_workflows import Database, Task, Workflow

    workflow = Workflow(
        name="study",
        database=Database(path="state/study.sqlite"),
        tasks=[Task(name="solve", commands=["echo done"])],
    )
    ```

=== "YAML"

    ```yaml
    workflow:
      name: study
      database:
        backend: sqlite
        path: state/study.sqlite
      tasks:
        - name: solve
          commands: [echo done]
    ```

Relative YAML paths start at the file declaring the path, even when a later
layer changes other settings. Python and CLI paths start at the current
working directory. Override the configured file for a new run with
`conduct(workflow, database=Database(path="state/second.sqlite"))` or run

```sh
common-workflows conduct --spec study.yaml --directory runs/second --database state/second.sqlite
```

Choose a fresh file for every run, including forks. Missing parent directories
are created. Keep the database outside the shared Slurm directory and the
run's `work/` and `attempts/` trees. For a custom location, the run directory
contains `.database.json` with the absolute database path and expected run ID.
Keep both in place. Continue to pass the run directory to `resume`, `viz`,
`diagnose` and other lifecycle commands.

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
