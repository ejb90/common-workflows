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

Set `result_store` on the root workflow to a dedicated local directory
separate from the run directory, database and any shared work directory. Use the same store for producers
and consumers. Relative store paths resolve from the invocation directory.
Choose a location with enough space for copies of the selected files.

### Choose what to publish

Add `result` to the producing task. A task can restart from one result and
publish a new one. Each publication records its immediate parent ID.

| Setting | What goes into the result |
| --- | --- |
| `name` | A required label. Several results can share a name. |
| `include_inputs` | Defaults to true. Save the task's staged inputs as they were before the command ran. Set to false to omit them. |
| `artifacts` | Map names to declared output paths relative to the task directory. Defaults to an empty mapping. |
| `metadata` | Optional string keys and values, such as a solver version and mesh label. |

For example, declare `frames` as an output with `kind: directory` and add
`artifacts: {visualisation: frames}` to save the whole directory tree.
Only select the outputs you want to keep. Check the input list for sensitive
files or large datasets before enabling publication.

Publication follows successful execution and verification of **all** declared
outputs. A failed check blocks publication even if the process exited zero.
On Slurm, the submission host waits for terminal scheduler evidence and
a successful receipt. A submission acknowledgement alone produces no result.

### Select what to restore

Set `restart.result` to the exact 32-character lowercase hexadecimal result ID.
Quote the ID in YAML. The runner checks the manifest and copies the selected
files to their original relative paths in the new task's workspace.

- `restart.include_inputs` defaults to true. To change a parameter file, add an
  ordinary input with the same destination. This replaces that inherited input
  for this run only. Set `include_inputs: false` to supply all inputs yourself.
- Omit `restart.artifacts` to take every named artifact. Use a list such as
  `[checkpoint]` for a subset or `[]` for inputs only.
- A restored artifact can also be a declared output at the same path. This
  lets a solver update its private checkpoint or append frames in place.
  Use an [output check](outputs.md) such as `fresh: true` when the solver
  must rewrite a file. Existence alone can pass for an untouched checkpoint.
- To pass a checkpoint to a third run, declare it as an output again and
  include it in the new `result.artifacts`. The input snapshot includes
  inherited and explicit inputs. It does not automatically republish artifacts.

Missing entries, unsafe links or a checksum mismatch in requested files
prevent the consuming command from starting. Check the recorded IDs with
[`diagnose`](../cli.md#diagnose) and use
[`LocalResultStore.verify`](../reference/index.md#simulation-results)
to check an entire result. Keep the store writable only by trusted users.
Checksums detect corruption but cannot establish who created a result.

### Publication and recovery

The runner captures inputs under `result-inputs/<attempt>` inside the run
directory before starting the task. The store prepares verified copies in
a temporary directory and renames it to `objects/<id>`. Each object contains
`manifest.json`, its checksum `manifest.sha256` and, when selected,
`inputs/` and `artifacts/`. The result ID is the publishing attempt ID.
Repeated publication verifies an identical existing result and rejects a
conflicting manifest.

If the launcher stops during publication with the task in `checking`, keep
the workspace, input capture and store intact. Preview recovery with
`common-workflows reconcile DIRECTORY`. If it reports `repeat verification`,
use `common-workflows reconcile DIRECTORY --apply` to repeat the checks
and finish publication. This can also release eligible successors.
See [interrupted runs](../guides/recovery.md#recover-an-interrupted-run).

Resume and fork validate published results and selected restart files for
the prerequisites they reuse. Forked steps retain the original result IDs.
Keep the prior run available when you use `--prior`. A new simulation that
uses only `restart.result` can read the store independently.

This release uses a local filesystem. The versioned manifest stores relative
paths and IDs separately from the store location. Shared filesystem and remote
storage backends, compression and archive retention are future work.

Attach [archives](archives.md) to steps when verified outputs need a separate durable copy.
