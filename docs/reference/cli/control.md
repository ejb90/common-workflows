# Control a run and export results

## retry

Inspect a failed run before requesting one more attempt. Substitute the
failed task's full address and the attempt ID shown by `viz`.

```sh
common-workflows viz runs/failed --attempts
common-workflows diagnose runs/failed --attempt ATTEMPT_ID
common-workflows retry runs/failed study/solve
```

The last command uses the task's saved retry settings, or its original
settings if it has no retry policy. It can release skipped successors.
For Slurm this can submit new jobs. See [retry eligibility and checkpoint
selection](../../guides/recovery.md#retry-a-failed-task).

If [several parallel tasks failed](../../guides/recovery.md#retry-several-failed-parallel-tasks),
retry each failed address separately. The command reports the whole run's
status. Check `viz --attempts` before repeating a request, since another
failed task can keep the run failed after the selected task succeeds.

To supply your own retry settings, save a YAML mapping in `override.yaml`.
Put retry fields directly at the top level. This example assumes the
failed task declared a checkpoint called `progress`.

```yaml
inputs:
  - checkpoint: progress
    destination: seed
commands:
  - read -r n < seed
  - echo "$((n + 2))" > answer
```

Use this command **instead of** the retry above. Run only trusted overrides.
Relative external input paths in the override resolve from the invocation
directory.

```sh
common-workflows retry runs/failed study/solve --override override.yaml
```

## resume

Continue a paused run in place. The launcher checks saved evidence and uses
the stored specification, so editing the original YAML does not change this
run. Use `--jobs N` to set the concurrency limit for this invocation.

```sh
common-workflows resume runs/demo --jobs 2
cat runs/demo/work/demo/total/answer.txt
```

The result is `13`. To run just the reduction again, fork with `conduct`.
This checks the prerequisite definitions, inputs and declared outputs,
then copies reusable artifacts into the new directory. The original stays
intact.

```sh
common-workflows conduct examples/local.yaml --prior runs/demo --start-at demo/total --directory runs/repeated
common-workflows viz runs/repeated --table
```

## mediate

The local Bash wrapper calls this command automatically. Slurm tasks use
`reconcile --apply` or [automatic mediation](../../guides/slurm.md#automatic-mediation)
to check scheduler evidence. To replay one saved local exit
receipt manually, use the **attempt ID** of a launched task from `viz`.
For example, set `ATTEMPT` to the ID for `demo/total` before running this
command.

```sh
common-workflows mediate runs/demo "$ATTEMPT"
```

For the current attempt the command reads `attempts/ATTEMPT/exit`.
A zero exit queues output checks. A nonzero exit records an attempt failure
and can trigger a retry. A duplicate report or a late callback for a
superseded attempt prints `ignored`.
If the launcher has stopped, use `reconcile` to process pending work.

## reconcile

Preview recovery first. Add `--apply` to replay receipts, repeat interrupted
checks and run pending actions. `--jobs N` controls local concurrency.

```sh
common-workflows reconcile runs/demo
common-workflows reconcile runs/demo --apply --jobs 2
```

For a [lost Slurm acknowledgement](../../guides/recovery.md#recover-a-lost-slurm-acknowledgement),
set `TOKEN` to the saved batch token. Preview first, then supply the verified
allocation ID with `--job-id` and `--apply`. For an array use the parent ID.
Adoption attaches IDs only. Run ordinary reconciliation separately to advance
the workflow.

```sh
common-workflows reconcile local-run --adopt-batch "$TOKEN"
common-workflows reconcile local-run --adopt-batch "$TOKEN" --job-id 8123 --apply
```

An unresolved attempt may still be running. Only after confirming it has
stopped, use `--apply --fail-attempt ATTEMPT` to record a failure for an
unresolved attempt. This may release more work under a continue policy.
See the [recovery guide](../../guides/recovery.md) before intervening.

## cancel

To stop an active run, open a second terminal and supply its directory.

```sh
common-workflows cancel runs/demo
common-workflows viz runs/demo --table
```

Cancellation stops admission and asks the foreground launcher to terminate
running tasks. A `cancelling` status means confirmation is pending. If the
launcher has gone away, inspect the processes and use the recovery guide.
A completed run keeps its existing status.
## archive-result

Archive artifacts by result ID from a local result store. The producing run
directory can be absent. The command verifies and copies the artifacts in the
calling process and prints the published archive path.

```sh
common-workflows archive-result RESULT_ID \
  --result-store .common-workflows/results --destination archives \
  --artifact checkpoint --name checkpoint-only
```

| Option | Purpose |
| --- | --- |
| `--result-store PATH` | Required path to the local store that published the result. |
| `--destination PATH` | Required archive root. Directory archives live at `PATH/<result_id>/<name>/`. |
| `--artifact NAME` | Select a published artifact by name. Repeat to select several, or omit to include all published artifacts. |
| `--name NAME` | Archive name. Defaults to `default`. |
| `--compression gzip` | Write `PATH/<result_id>/<name>.tar.gz`. |
| `--container-mode OCTAL`, `--container-owner OWNER`, `--container-group GROUP` | Set metadata on the published directory or tar file. |
| `--contents-mode OCTAL`, `--contents-directory-mode OCTAL` | Set permissions on archived output files or directories, respectively. |
| `--contents-owner OWNER`, `--contents-group GROUP` | Set ownership on archived outputs. For gzip archives, the values go into the tar headers. |

Pass owners and groups as names or numeric IDs. See the
[archive settings](../../guides/files.md#set-archive-permissions-and-ownership)
for directory layout and defaults.

Repeating a command verifies and reuses a matching archive. A conflict or
checksum mismatch returns a nonzero exit code. See the
[example using the bundled workflow](../../examples/cookbook/runs/archive.md#archive-by-result-id).
