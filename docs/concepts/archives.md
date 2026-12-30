# Archives

An `Archive` is a named copy of verified outputs. Attach one archive or a
list of archives to a task or workflow. A profile can select particular
declared outputs, or include all of them.

## Choose how to create an archive

| Source | Command or setting | When the copy runs |
| --- | --- | --- |
| A task's declared outputs | Set `archive` on the task or its workflow. | During output verification on the submission host. |
| An earlier task in the same run | Add a task with `archive_from`. | When that task is admitted, using its own scheduler. |
| A successful task in an existing run | Use `archive create`. | On the submission host or in a standalone Slurm job. |
| A published result | Use `archive-result RESULT_ID`. | In the calling process, using the result store. |

An archive preserves a copy. The run and result store remain the sources for
workflow recovery and result ID restarts.

## Archive during output verification

```python
from pathlib import Path

from common_workflows import Archive, Output, Task

backup = Archive(name="backup", destination=Path("archives"))
summary = Archive(
    name="summary",
    destination=Path("archives"),
    outputs=[Path("answer")],
)
task = Task(
    name="solve",
    commands=["solve"],
    outputs=[Output(path="answer"), Output(path="solver.log")],
    archive=[summary, backup],
)
```

The runner writes each archive under `<destination>/<run_id>/<step_address>/<attempt>/`
as a `<name>/` directory by default, or as `<name>.tar.gz` with gzip
compression enabled. Both layouts include a versioned `manifest.json` with
the run, step and attempt identity and SHA-256 checksums. Files retain paths
relative to the step workspace under `files/`.

Publication happens on the submission host during verification, after output
checks and before the step succeeds. If publication fails, the step fails
and the workflow applies its configured failure policies. The command exit
code remains in the run history. The runner uses
a temporary directory, verifies the copied files and publishes the completed
archive by rename. A matching existing archive can be reused during
reconciliation. Conflicting contents are left in place and reported.

YAML defines reusable profiles in a top-level `archives` mapping and names
them on a step with `archive: backup` or `archive: [summary, backup]`.

See the [archive guide](../guides/files.md#archive-outputs) for selection,
permissions and filters, and the [Python and YAML example](../examples/cookbook/runs/archive.md).

## Schedule an archive step

A task with `archive_from` copies verified outputs from an earlier step of the
same run. It takes its own scheduler slot, can run alongside other tasks
within a parallel group, and can be retried independently. The archive uses
the producer's address and successful attempt in its path. Diagnostics show
the archive under the task that copied it.

See the [scheduled archive example](../examples/cookbook/runs/archive-step.md).

## Archive a stored result

A published [simulation result](results.md) can be archived
by ID from its local result store, even after the producing run directory is
gone. Select artifacts by their published names, such as `checkpoint`, and the
archive retains their stored relative paths, such as `restart.dump`.

The archive lives at `<destination>/<result_id>/<name>/`, with the artifact
copies under `files/`. The `manifest.json` records the result ID, producing
run, step and attempt, and the selected artifact names, paths and checksums.
The result store remains the source for restart and fork operations.

See the [stored result example](../examples/cookbook/runs/archive.md#archive-by-result-id).

## Archive after a run

Use the [standalone archive CLI](../reference/cli/control.md#archive) to
archive a successful step without changing its workflow definition. It
supports a preview, CLI options, TOML defaults and independent Slurm jobs.
The source attempt and checksums are frozen before submission.

For a successful run at `runs/demo`, preview and create a gzip archive of
`demo/total`. Use the path returned by `create` for the subsequent checks:

```sh
common-workflows archive create runs/demo --step demo/total \
  --destination archives --name total --compression gzip --dry-run
common-workflows archive create runs/demo --step demo/total \
  --destination archives --name total --compression gzip
common-workflows archive inspect archives/RUN_ID/demo/total/ATTEMPT/total.tar.gz
common-workflows archive verify archives/RUN_ID/demo/total/ATTEMPT/total.tar.gz
```

Replace `RUN_ID` and `ATTEMPT` with the values reported by `create`. Both
`inspect` and `verify` check the published data against its manifest and print
the inventory. Both work after the source run is removed. A missing or changed file fails
verification. For a scheduled copy, [reconcile the standalone run](../reference/cli/control.md#submit-a-standalone-archive-to-slurm)
before checking publication.
