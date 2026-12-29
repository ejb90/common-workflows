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
