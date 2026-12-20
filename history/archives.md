# Step archives

The [archive example](../docs/examples/cookbook/runs/archive.md) attaches
two reusable profiles to one task. A workflow can also publish its own
declared outputs when the group finishes. For attached profiles, publication runs on the submission
host during the existing verification phase, before the success transition.
This keeps step addresses stable and lets recovery replay the same attempt.

Each profile publishes independently. The runner checks the source against
the verified output digests, copies into a temporary directory, verifies the
copy and checks the source again before renaming. A version 1 manifest
identifies the run, step, attempt and profile and records SHA-256 digests
for the selected paths. A matching archive can be reused on replay.
Conflicting files or manifests fail verification without overwriting them.

On 2026-12-20 local Bash and simulated Slurm tests covered selected files,
directory outputs, interrupted transfers, changed sources, corrupted copies,
and suppression of automatic retries after archive failure. The command's
zero exit remained available and the dependent task stayed skipped. Separate
checks covered workflow publication, unsafe links and conflicting replay.

All 16 archive tests passed on Python 3.12, 3.13 and 3.14. After a simulated
lost database commit, two reconciliation passes preserved the published
files and launched the successor once. A fresh wheel installation created
both example archives and reported their paths in `diagnose`. The dry run
created neither archive.

## Archive stored results by ID

The Python function `archive_result` and the `archive-result` command read
a local result store independently of the producing run. They select artifacts
by name and preserve their relative paths. The archive inventory records the
result ID, producing run, step, attempt, artifact names and content digests.
A selection can be replayed under the same archive name. Use a different
name for a different selection.

On 2026-12-20 the 16 new regression cases passed alongside the existing
archive and result tests (53 passed). They removed the producing run before
export, checked file and directory selections and compared the source bytes
and modification times. They also covered unsafe links, missing or changed
files, conflicts, invalid selections and destinations inside the store.
A fresh wheel installation ran `examples/results.yaml`. After moving the run
directory, the CLI exported only `checkpoint` and the archived `restart.dump`
matched the original byte for byte.

[Registering archives as result locations](../PLAN.md#archiving) remains
open. These checks used local storage and no live scheduler.

## Scheduled archive tasks

On 2026-12-20 an explicit `archive_from` task became available for long
transfers. Its producer must finish successfully first. The archive task
uses the regular scheduler, attempt, receipt and retry paths. A parallel
group can admit it alongside analysis of the same outputs. The group waits
for both tasks according to its success policy.

The submission host embeds the producer identity, paths, recorded digests and
profiles in the payload. The worker reads this request without opening the
run database. It checks the files, copies them and verifies publication.
The submission host checks the manifest and selected paths after receiving
completion evidence. The archive directory uses the producer attempt so an
archive retry can reuse a completed copy. The archive task has its own
attempt history and diagnostic paths.

A fresh wheel ran a local parallel archive and report with an explicit
120-second Bash wallclock. Local and simulated Slurm regressions exercised
dependency validation, parallel admission, changed producer files and retry
without rerunning the producer. The simulated archive requested its own
partition while analysis remained eligible on a separate job. All 11 archive
step cases passed on Python 3.12, 3.13 and 3.14. The [cookbook example](../docs/examples/cookbook/runs/archive-step.md)
also passed Python and YAML equivalence checks. Real transfer partition acceptance remains
in the [Gate 5 checklist](../PLAN.md#gate-5-acceptance).
