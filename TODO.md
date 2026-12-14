# Gate 5 · Slurm pilot

## Implemented and verified offline

- [x] Validate Slurm CPU layouts, memory, wallclock and array limits in Python and YAML.
- [x] Group eligible parallel siblings, freeze the array map and render Bash jobs.
- [x] Integrate submission, scheduler IDs, accounting, cancellation and recovery with the run tree.
- [x] Keep SQLite on the submission host and put jobs and results in a separate shared directory.
- [x] Add offline previews, worked examples, simulated integration tests and contributor instructions.
- [x] Run the full suite on Python 3.12, 3.13 and 3.14, strict docs, Ruff, mypy, wheel installation and the offline CLI preview.

The three-element example produced 540 using simulated Slurm clients and real Bash payloads. No live scheduler was available. Use [the pilot guide](docs/guides/slurm.md) for the expected layout and commands.

## Cluster acceptance still required

- [ ] Verify compute-node mounts, CLI permissions, site resource limits, accounting and environment on a real test partition.
- [ ] Run serial and parallel jobs, throttled and split arrays, cancellation, timeout, lost receipts and delayed accounting on that partition. Compare element IDs and outputs to the frozen maps.
- [ ] Measure submission and reconciliation costs at representative scale before choosing production defaults.

## Follow-up implementation

- [ ] Consider building a reproducible test environment with Slurm installed to exercise job submission, arrays, accounting and cancellation without relying on a shared HPC cluster.
- [ ] Add automatic adoption of jobs after an ambiguous submission, with token and ownership checks.
- [ ] Retry individual failed elements with fresh attempt IDs and new receipt directories.

## Deferred

- PostgreSQL and multi-host database writers are outside this iteration.
- Gate 4 dynamic expansion remains separate from static Slurm arrays.
