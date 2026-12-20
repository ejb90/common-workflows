# Store history outside the run directory

Keep SQLite on a local disk while you choose where working files and logs go.
The example creates a fresh database at `state/mesh.sqlite` and pauses after a
single task. Resume needs only the run directory.

Start from the checkout root. Choose a new database filename each time you
try the example, including when switching tabs.

=== "Python"

    Save as `database.py` and run `uv run python database.py`.

    ```python
    from pathlib import Path

    from common_workflows import Database, Task, Workflow, conduct, resume

    db = Path("state/mesh.sqlite")
    workflow = Workflow(
        name="mesh",
        database=Database(path=db),
        tasks=[
            Task(name="generate", commands=["echo 400 > cells"]),
            Task(name="finish", commands=["echo complete"]),
        ],
    )
    run = conduct(workflow, stop_after="mesh/generate")
    assert run.status == "paused" and db.is_file()
    print(run.directory)
    finished = resume(run.directory)
    assert finished.id == run.id and finished.status == "succeeded"
    ```

=== "YAML"

    Save as `database.yaml` in the checkout root.

    ```yaml
    workflow:
      name: mesh
      database:
        backend: sqlite
        path: state/mesh.sqlite
      tasks:
        - name: generate
          commands: ["echo 400 > cells"]
        - name: finish
          commands: ["echo complete"]
    ```

    ```sh
    uv run common-workflows conduct --spec database.yaml --directory runs/mesh --stop-after mesh/generate
    uv run common-workflows resume runs/mesh
    uv run common-workflows viz runs/mesh
    ```

## What to look for

Both tasks finish in the same run. Its directory contains `.database.json`,
which records the absolute path and run ID. Keep that file and the database in
place. YAML paths start beside the declaring file. Relative Python and CLI
paths start in your current directory.

For another run, override the file with `--database state/second.sqlite` or
pass `database=Database(path=Path("state/second.sqlite"))` to `conduct`.
See [database access](../../../concepts/database.md) for Slurm requirements.
