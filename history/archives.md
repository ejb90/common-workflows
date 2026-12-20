# Step archives

The [archive example](../docs/examples/cookbook/runs/archive.md) attaches
two reusable profiles to one task. A workflow can also publish its own
declared outputs when the group finishes. Publication runs on the submission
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

The [remaining work](../PLAN.md#archiving) includes direct selection from
stored results, registration of additional locations and compression.
No live scheduler or shared HPC filesystem was used for these checks.
