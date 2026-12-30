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

## archive

Create an archive from a successful step in an existing run. The command
uses that attempt's recorded output digests and checks its source files.
Select the full step address shown by `viz`.

```sh
common-workflows archive create runs/demo --step demo/total \
  --destination archives --name total --compression gzip --dry-run
common-workflows archive create runs/demo --step demo/total \
  --destination archives --name total --compression gzip
```

The preview reports the selected paths and effective settings without creating
an archive or scheduler job. Actual publication returns a JSON report with the archive location.
The source run and its history remain unchanged. Repeat the command to verify
and reuse a matching publication. A conflicting archive causes an error.

### Archive options and TOML defaults

Pass settings as command-line options or put them in an `[archive]` table.
The command reads `${XDG_CONFIG_HOME:-~/.config}/common-workflows/config.toml`
when present. `--config archive.toml` overrides those defaults. Explicit CLI
options override the resulting TOML settings. Relative destination and job
directory paths in TOML resolve beside the declaring file. Relative paths
passed on the CLI resolve from the invocation directory.

```toml
[archive]
step = "demo/total"
destination = "archives"
name = "total"
compression = "gzip"
outputs = ["answer.txt"]
include = ["**"]
exclude = ["*.tmp"]

[archive.container]
mode = "0640"

[archive.contents]
mode = "0640"
directory_mode = "0750"
```

```sh
common-workflows archive create runs/demo --config archive.toml --dry-run
common-workflows archive create runs/demo --config archive.toml --name review
```

Use `--output PATH`, `--include PATTERN` and `--exclude PATTERN` repeatedly
to select verified output paths and filter their contents. Metadata options
use the same names as `archive-result`, including `--container-mode`,
`--contents-mode`, `--contents-directory-mode`, and owner and group settings.
See [archive permissions](../../guides/files.md#set-archive-permissions-and-ownership)
for the distinction between container and contents metadata.

### Submit a standalone archive to Slurm

Set a named profile in the main TOML configuration or the archive TOML.
`--slurm` selects `default`, and `--scheduler-profile transfer` selects
`[slurm.transfer]`. Account, partition and resource settings can be overridden
on the command line. Use `--local` to override `slurm = true` from TOML.

```toml
[slurm.default]
partition = "transfer"
account = "project"
wallclock = "01:00:00"
cpus_per_task = 1
memory_per_node_mb = 1024

[archive]
slurm = true
scheduler_profile = "default"
job_directory = "archive-job"
shared_directory = "/shared/project/archive-job"
```

```sh
common-workflows archive create runs/demo --config archive.toml --dry-run
common-workflows archive create runs/demo --config archive.toml
common-workflows archive status archive-job
common-workflows viz archive-job
common-workflows reconcile archive-job --apply
```

The job directory contains the standalone workflow's SQLite database and
must stay on the submission host. Use a fresh shared directory visible at
the same absolute path to both hosts. The source files and destination also
need to be accessible to the archive worker. The worker needs an installed
`common-workflows` package.

The submission freezes the source attempt, output digests, archive settings
and effective scheduler settings. A scheduler acknowledgement confirms
submission. `archive status` verifies the publication once the workflow
succeeds. Use ordinary reconciliation to collect terminal scheduler evidence,
read the receipt and finish the workflow. Slurm errors, cancellations and
missing evidence use the same diagnostics and recovery paths as other runs.

### Inspect and verify a published archive

Both commands accept a directory archive or gzip TAR archive and return JSON.
They verify the manifest and contents independently of the source run.

```sh
common-workflows archive inspect archives/RUN_ID/STEP/ATTEMPT/default
common-workflows archive verify archives/RUN_ID/STEP/ATTEMPT/default.tar.gz
```

Use the actual publication path printed by `archive create`. A missing,
unsupported or corrupt archive returns a nonzero exit code. These checks can
still be used after the source run directory has been removed.

### Find published archives

List archives beneath a destination root. Filter by source run ID or result
ID when several producers share the same root:

```sh
common-workflows archive list archives
common-workflows archive list archives --run-id RUN_ID
common-workflows archive list archives --result-id RESULT_ID
```

The command reads the published archive inventory. Use the returned archive
path with `inspect`, `verify` or `restore`.

### Restore an archive

Restore into a new destination. Preview the selection before writing files:

```sh
common-workflows archive restore archives/RUN_ID/demo/total/ATTEMPT/total.tar.gz \
  restored-total --dry-run
common-workflows archive restore archives/RUN_ID/demo/total/ATTEMPT/total.tar.gz \
  restored-total
```

Replace the archive path with a path returned by `archive create` or
`archive list`. The destination must not already exist. To restore selected
paths, repeat `--path` with paths relative to the archive's `files/` tree:

```sh
common-workflows archive restore archives/RUN_ID/demo/total/ATTEMPT/total.tar.gz \
  restored-answer --path answer.txt --dry-run
common-workflows archive restore archives/RUN_ID/demo/total/ATTEMPT/total.tar.gz \
  restored-answer --path answer.txt
```

For a directory output named `frames`, `--path frames/one` selects an
individual file or subdirectory. A preview returns the selected relative
paths in its JSON `selected` list.

The command verifies the complete archive before publishing the destination.
It rejects unsafe paths, links and special files. Owner, group and permission
restoration is optional; add `--restore-metadata` only when the archived
metadata is appropriate for the destination host.
