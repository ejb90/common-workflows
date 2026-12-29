# Results and archives

## Simulation results

Use the [three-run example](../examples/cookbook/runs/results.md) to
publish a result and select a parent. `run.results` maps step addresses to
published IDs. For an existing run, inspect `result_id` and `parent_result_id`
on each step in `diagnose(directory).steps`.

`LocalResultStore(root).get(result_id)` checks the manifest and returns a
`SimulationResult`. Use `verify(result_id)` to check all files too. Version 1
records `id`, `name`, `run_id`, `address`, `attempt`, `parent_id` and `metadata`.
The `inputs` mapping uses destination paths as keys. The `artifacts` mapping
uses the names you chose. Each entry has `path`, `kind`, `size_bytes` and
`sha256`. For directories, the size sums the file sizes and the digest
covers names and content recursively.

To check a subset without staging files, call
`store.verify_selected(result_id, inputs=["increment.txt"], artifacts=["checkpoint"])`.
Supply both lists, using `[]` for an empty selection. The method raises
on a missing or changed entry. `store.materialize(result_id, destination,
inputs=["increment.txt"], artifacts=["checkpoint"])` copies those entries
into a directory without replacing existing files. Both operations belong
to the `ResultStore` protocol. The [root workflow setting](../concepts/results.md#choose-a-store)
selects the implementation. For direct access, construct `LocalResultStore(root)`,
`SharedResultStore(root, identity)` or `RemoteResultStore(url)`. The
`archive-result` command still takes a filesystem directory.

::: common_workflows.Result

::: common_workflows.Restart

::: common_workflows.SimulationResult

::: common_workflows.Artifact

::: common_workflows.ResultStore

::: common_workflows.LocalResultStore

::: common_workflows.SharedResultStore

::: common_workflows.RemoteResultStore

## Schedule an archive task

Set `archive_from` to the full workflow address of a producer that is
guaranteed to finish before the archive task. Set `archive` to one or more
profiles selecting the producer's declared outputs. Omit `commands`, `inputs`,
`outputs`, `checkpoints`, `result` and `restart`. You can set `scheduler`,
a timeout and a retry policy. Retry policies for archive tasks cannot override
commands or inputs.

See the [scheduled archive example](../examples/cookbook/runs/archive-step.md).

## Archive a stored result

`archive_result(result_id, *, result_store, destination, artifacts=None, name="default", compression=None, container=None, contents=None)`
returns the published directory or gzip file as a `Path`. Supply the local result store and
archive root as paths. `artifacts` selects published artifact names. Omit it
to copy all published artifacts. The producing run directory is optional.

```python
from pathlib import Path

from common_workflows import archive_result, conduct, load_spec

workflow, _ = load_spec(Path("examples/results.yaml"))
run = conduct(workflow)
archive = archive_result(
    run.results["study/solve"],
    result_store=Path(".common-workflows/results"),
    destination=Path("archives"),
    artifacts=["checkpoint"],
    name="checkpoint-only",
)
```

The function verifies the stored artifact checksums and writes
`<destination>/<result_id>/<name>/manifest.json` and the selected artifacts
under `files/`. With `compression="gzip"`, both entries are inside
`<destination>/<result_id>/<name>.tar.gz`. Pass `ArchiveMetadata` to
`container` or `contents` to set the corresponding permissions or ownership.
A repeat verifies and reuses a matching archive. Conflicting or altered
contents raise an error. See the [archive settings](../guides/files.md#set-archive-permissions-and-ownership) and
[stored result example](../examples/cookbook/runs/archive.md#archive-by-result-id).
