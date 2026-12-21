# Common Workflows delivery plan

This file tracks remaining work and acceptance criteria. Current behaviour and
usage live in the [documentation](docs/index.md) and [README](README.md).
See the [milestone history](history/plan-milestones.md) for completed
checklists, design context and dated verification evidence.

## Status

Gates 1–3 are complete. Static suites, parameter grids, file contracts,
diagnostics, visualization controls, [verified local results](history/simulation-results.md),
[checkpoint retries](history/retries.md) and [scheduled archive tasks and exports
by result ID](history/archives.md) are implemented.
[Retry recovery checks](history/retries.md#concurrent-recovery-and-cancellation)
cover manual retries under parallel stop policies, cancelled delays, stale
callbacks and competing launchers. Gate 5 has passed simulated and isolated
single-node Slurm testing.
Real-site acceptance remains open. Gate 4 and PostgreSQL are deferred.

## Ranked next work

### 1. Make CLI output clear and colourful

Click handles commands and errors, and Rich currently renders only the `viz`
tree and table. Their state labels have no styles. Run summaries, diagnostics,
the event timeline, reconciliation and compact previews use plain `click.echo`
text. The earlier `viz` milestone called for a Rich tree, status table and
timeline; see [milestone history](history/plan-milestones.md).

- [ ] Define one CLI presentation layer with a small, consistent state palette
  and semantic headings, counts, actions, paths and identifiers. Use Rich for
  human views of `conduct`, `resume`, `retry`, `cancel`, `reconcile`, `diagnose`,
  `viz` (tree, table and timeline) and `conduct --dry-run --compact`. Keep
  Click for parsing and command errors. Make warnings and next actions easy to
  find, including failed steps within an overall successful run.
- [ ] Preserve plain machine output for `viz --json`, `diagnose --json`,
  `diagnose --events`, `diagnose --export`, `conduct --dry-run`, `--list-models`
  and path or ID outputs used by scripts. Keep their schemas, stdout, exit
  codes and Python API behaviour stable. Keep verbose logs on stderr.
- [ ] Detect terminal colour support; respect `NO_COLOR` and non-TTY output.
  Keep all states understandable without colour. Handle narrow terminals and
  long addresses, paths and Slurm IDs without losing actionable evidence.
- [ ] Add CLI regression coverage for terminal styling, plain redirected
  output, machine-readable modes, failure and partial-success reports, Slurm
  handoff and reconciliation, and narrow width. Update CLI usage and examples
  with representative human output. Run the relevant CLI tests and standard
  lint, type and documentation checks.

### 2. Recover lost Slurm submission acknowledgements

- [ ] Preview candidate jobs by batch token and explicitly adopt only a unique
  allocation matching the intended cluster, owner and expected array membership.
- [ ] Preserve the frozen index map. Leave zero, multiple and mismatched
  matches unresolved without resubmitting.
- [ ] Test cancellation during recovery, repeated apply and late evidence.

### 3. Graceful timeout and signals

- [ ] Verify external scheduler signals and receipt publication on an
  authorised partition. Measure startup delay and assess allocation deadlines
  when calculating the payload budget.

### 4. Additional result stores and archiving

#### Additional storage backends

- [ ] Implement a shared HPC filesystem backend behind `ResultStore`.
  Verify publication visibility, concurrent publishers, mount identity,
  permissions and recovery on an authorised filesystem.
- [ ] Implement remote storage with verified downloads, conditional publication
  and retry after interrupted transfers. Keep credentials out of snapshots
  and preserve the same result IDs and relative artifact paths.
- [ ] Evaluate read-only references separately. Keep verified private copies
  for checkpoints and visualisation files that will be updated.

#### Archiving

- [ ] Register verified archives as additional result locations. Test reuse and
  forks after relocation without modifying historical runs.
- [ ] Agree ingestion metadata and directory layout with `common-qa`, then
  implement and verify an export helper with an ingestion example.
- [ ] Add supported compression formats and safe extraction. Reject corrupt
  archives, traversal and unsafe links.
- [ ] Define retention and cleanup policies with preview commands and explicit
  destructive operations. Never remove the only verified copy.

Verify Python/YAML equivalence, local Bash and simulated Slurm behaviour,
checksum failures, missing files, symlinks and unchanged historical runs.
Keep real-cluster verification separate.

### 5. Shared task directories

- [ ] Define stable occurrence references, ordering, ownership, staging and
  cleanup. Reject concurrent writers and ambiguous references.
- [ ] Test nested groups, conflicting paths, restart and fork behaviour.

## Gate 5 acceptance

- [ ] Verify scheduler-managed requeue before replacing the current
  `--no-requeue` flag with user and site settings. Test restarted array
  elements, stale receipts, cancellation and duplicate successor prevention.
- [ ] Confirm the manual GitHub Actions workflow on Ubuntu x86-64.
- [ ] On an authorised test partition, verify mounts, permissions, environment,
  resource limits, accounting and element mapping. Exercise cancellation,
  timeout, lost receipts and delayed accounting with bounded jobs.
  Run an archive on a transfer partition alongside a compute task. Confirm
  the worker environment, shared paths, permissions and transfer wallclock.
- [ ] Measure submission and reconciliation costs at representative scale
  before choosing production defaults.

Keep simulated, isolated and site results separate. Record the authorised
target, account, partition, commands, versions, job IDs and observed evidence.
See the [Slurm test environment](integration/slurm/README.md) and
[Slurm guide](docs/guides/slurm.md). Routine tests must not submit to a shared
cluster.

## Decisions and lower-priority work

- [ ] Decide whether an optional submission-host monitor is needed. Define
  lifecycle, shutdown, restart and cancellation behaviour. Evaluate whether
  scheduling the monitor under Slurm is appropriate and how monitoring gaps
  are handled.
- [ ] Evaluate bounded scheduler command retries, preemption, node failures
  and shared-storage outages using operator diagnostics.
- [ ] Validate site-specific accounting plugins, GPU usage, permissions and
  controller formats. Keep missing metrics unknown.
- [ ] Consider optional runtime, source and container provenance after defining
  a site-specific allowlist.

## Deferred delivery

- [ ] **Gate 4** — Runtime dynamic suites, manifest-driven parameter spaces,
  deterministic sampling and bounded iteration. Validate zero, one, many,
  invalid and excessive counts, interrupted expansion, replay, cancellation
  and convergence limits. Static suites and Slurm arrays are already supported.
- [ ] **PostgreSQL** — Revisit when multi-host database writers are required.
  Run the same persistence tests against both databases when work resumes.
