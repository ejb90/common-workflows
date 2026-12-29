# Published results

A result stores verified copies of selected files from a successful task. Use its
ID to restore files into a later workflow.

Set `result_store` on the root workflow. Use the same store for producers
and consumers. A plain directory path selects the local store. Keep filesystem
stores separate from the run directory, database and Slurm work directory.
Relative paths resolve from the invocation directory.

## Choose a store

The examples below show the root workflow setting for a shared filesystem.
Provision the directory first and put the text `study-01` on a single line
in `/project/results/.store-id`. Use a distinct identity for each store.

=== "Python"

    ```python
    workflow = Workflow(
        name="study",
        tasks=[solve],
        result_store={"backend": "shared", "root": "/project/results", "identity": "study-01"},
    )
    ```

=== "YAML"

    ```yaml
    workflow:
      name: study
      tasks: [solve]
      result_store:
        backend: shared
        root: /project/results
        identity: study-01
    ```

The shared store checks the marker before access and again before publishing.
A missing or changed marker blocks access. Use a trusted mount that supports
atomic directory renames and the same user account across hosts. The marker
guards against mount mistakes. It does not authenticate the filesystem.
Verify permissions and publication visibility on your own mount before relying
on it. SQLite stays on the submission host.

For remote storage, replace the setting with an HTTPS object endpoint.

=== "Python"

    ```python
    workflow = Workflow(
        name="study",
        tasks=[solve],
        result_store={"backend": "remote", "url": "https://storage.example.org/study"},
    )
    ```

=== "YAML"

    ```yaml
    workflow:
      name: study
      tasks: [solve]
      result_store:
        backend: remote
        url: https://storage.example.org/study
    ```

Use a service that supports GET, conditional PUT with `If-None-Match: *`,
and immediate read-back. The submission host uploads and verifies content
before publishing the manifest. An interrupted transfer can leave unreferenced
content. The client makes up to three attempts for transport failures,
HTTP 408, 429 or server errors. Downloads use temporary disk space for all
selected files and preserve relative paths and contents. POSIX ownership
and permissions do not transfer.

Keep secrets out of the endpoint because it appears in snapshots. URLs with
user credentials, queries or fragments are rejected. Plain HTTP is restricted
to loopback tests. The client does not follow redirects or supply login credentials.

## Choose what to publish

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

## Select what to restore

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
[`diagnose`](../reference/cli/inspect.md#diagnose) and use
[`LocalResultStore.verify`](../reference/results.md#simulation-results)
to check an entire result. Keep the store writable only by trusted users.
Checksums detect corruption but cannot establish who created a result.

## Publication and recovery

The runner captures inputs under `result-inputs/<attempt>` inside the run
directory before starting the task. Filesystem stores prepare verified copies in
a temporary directory and rename it to `objects/<id>`. Each object contains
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

Attach [archives](archives.md) to steps when verified outputs need a separate durable copy.
