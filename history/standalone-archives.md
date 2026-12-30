# Standalone archive CLI

The standalone archive command uses saved successful attempts and the existing
archive publisher. It freezes source identity, output digests and effective
settings before a Slurm worker is submitted. The source run stays unchanged.

The main TOML configuration supplies archive defaults and named Slurm profiles.
An explicit archive TOML overlays that configuration, followed by explicit CLI
arguments. Filesystem paths declared in TOML are relative to that file.

Local publication and Slurm publication share archive formats, filtering and
metadata settings. The standalone job keeps its own local database and shared
workspace. Ordinary reconciliation handles scheduler evidence and receipts.
The status command independently verifies a publication after the job succeeds.

These implementation notes describe the command contract. Production transfer
partition checks remain in Gate 5 and require an authorised target.

Local and simulated Slurm tests cover directory and gzip verification after
source removal, CLI/TOML precedence, immutable source evidence, job status,
changed and corrupt files, cancellation, scheduler failure and lost submission
acknowledgements. Filtered job requests freeze the selected digests before
submission. Ruff, ty, strict documentation and the wheel build pass.
The isolated installed wheel exposes the archive commands.

## Discovery and restore

`archive list` verifies discovered publications and filters by source run or
result ID. A corrupt candidate causes an error, so the listing cannot imply
that an invalid copy is usable. `archive restore` verifies the whole directory
or gzip TAR archive before staging all contents. It can publish all outputs or
selected paths, including a path within a declared directory output. The
runner verifies staged files against the saved manifest, then renames the
selected tree into a new destination. Existing destinations are rejected.
Archived modes and ownership are restored only with `--restore-metadata`.

Local tests cover both formats after the source run is removed, selected
paths, destination collisions, corruption, symbolic links and CLI preview.
Restore and listing do not modify the source run or archive.
The restore regression tests also cover a destination created between
preflight and publication. Final publication uses an atomic no-replace
directory rename on Linux and macOS, so an existing empty directory is
preserved. The focused archive and configuration suite passed on Python
3.12–3.14 in locked nox environments on 2026-12-30.
