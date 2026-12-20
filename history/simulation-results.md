# Verified simulation results

Phases 1–4 deliver cross-run reuse through a local store. See the
[restart contract](../docs/concepts/restarts.md#simulation-results) and
[Python and YAML examples](../docs/examples/cookbook/runs/results.md).

1. **Identity and storage.** The publishing attempt UUID identifies a version 1
   manifest independently of paths and file content. A direct lookup by ID
   avoids maintaining a second index. The `ResultStore` protocol separates
   publication, lookup, verification and staging from filesystem layout.
2. **Publication.** The submission host captures staged inputs before execution
   and verifies every declared output before publishing selected artifacts.
   It verifies copies under a private temporary directory and publishes the
   complete object by rename. Replaying the same attempt checks the existing
   object. A conflict cannot replace it.
3. **Restart.** A consumer selects a fixed parent ID. Ordinary inputs may
   override inherited inputs at the same destination. Only restored named
   artifacts can coincide with output paths. Each consumer receives copies.
4. **Recovery and provenance.** Saved transitions record published IDs.
   Diagnostics report the parent and result without reading the store.
   Resume and fork revalidate evidence. Reused steps retain their original
   result IDs. An interruption after publication and before the successful
   transition can be reconciled without rerunning the command.

## Acceptance evidence

The tests in `tests/test_results.py` and `tests/test_result_store.py` exercised
three chained runs with local Bash and separately with a simulated Slurm client
running generated Bash scripts. Earlier run directories were removed between
runs. The solver changed its own input, appended to a checkpoint and extended
a visualisation directory. The third run overrode the saved input. Each prior
result still verified. A separate simulated scheduler failure prevented
publication despite a valid receipt.

Other checks covered conflicting and concurrent publication, interrupted copies,
replayed verification, altered or missing files, symlinks, selected artifacts,
forks, paused runs and unchanged historical evidence. The documented chain
produced frames 2, 4 and 6 while the first run retained only frame 2.

No shared storage backend, remote service or real Slurm cluster was tested.
See the [delivery plan](../PLAN.md) for archiving and additional storage work.

The locked Nox matrix passed on Python 3.12 and 3.13 (470 passed and two
skipped each) and Python 3.14 (472 passed). A fresh wheel installation
created a local result using the bundled YAML. After moving the store and
the original run out of their initial locations, a second run loaded the
same ID from the new store path and advanced the checkpoint from 2 to 4.
