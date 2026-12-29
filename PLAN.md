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
[Automatic Slurm mediation](docs/guides/slurm.md#automatic-mediation) is opt-in.
The callback and one-shot worker passed [simulated tests](history/slurm-mediation.md).
Real-site acceptance remains open. [Iteration](docs/concepts/iteration.md)
supports bounded local and Slurm searches. General runtime suite and
manifest-driven expansion under Gate 4 remain deferred, as does PostgreSQL.
The [CLI presentation update](history/cli-presentation.md) uses Rich Click
throughout the command tree.
The documentation groups concepts and recipes by topic, with separate
Python, YAML and CLI references. The README provides a single local demo.

## Delivery priorities

The implementation and this plan agree on the main feature boundaries.
The order below separates release blockers from work that can proceed without
cluster access. Detailed acceptance criteria follow.

| Priority | Work | Dependency |
| --- | --- | --- |
| 1 | Recover lost Slurm acknowledgements safely | Simulated scheduler and wrapper tests |
| 2 | Complete Gate 5 site acceptance, including signals and transfer jobs | Authorised target, account and partition |
| 3 | Finish attempt binding for layered configuration | Freeze payloads before staging or submission |
| 4 | Build the standalone archive utility and restore path | Existing verified archive formats |
| 5 | Add shared task directories and further result stores | Ownership and publication contracts first |
| 6 | Complete release compatibility checks and evaluate operational improvements | Installed wheel, Python matrix and site evidence |
| 7 | Extend iterator strategies after the first release | Stable scalar and Slurm contracts |

General Gate 4 expansion and PostgreSQL remain deferred. Site checks may run
in parallel with implementation once authorisation is available.

## Ranked next work

### 1. Recover lost Slurm submission acknowledgements

Recover batches whose steps are still `submitting` with a batch token and no
job IDs. The token is already the Slurm job name. A controller can accept
`sbatch` before the submission host records the reply.

1. **Record submission identity.** Before invoking `sbatch`, persist the
   intended cluster, submitting user, and earliest submission time alongside
   the existing batch token and member claims. Use the frozen `index.json`
   and compare its addresses, attempt IDs and indices with SQLite. Make any
   schema change additive. Older runs can be inspected, with adoption allowed
   only when the original identity can be established from saved evidence.
2. **Preview candidate allocations.** Add a read-only
   `reconcile DIRECTORY --adopt-batch TOKEN` preview. Search the intended
   cluster's live queue and accounting for the exact token in a bounded
   submission time window. Combine records for the same allocation across
   sources, distinguishing allocation and array element records from Slurm job
   steps. Report the candidate ID, cluster, user, observed indices and any
   missing or conflicting evidence. A single job must match a singleton
   claim. An array must account for every frozen index, including elements
   that have finished or are still pending. Zero matches, competing
   allocations, incomplete history and unavailable queries stay unresolved.
3. **Adopt an explicit candidate.** Require
   `reconcile DIRECTORY --adopt-batch TOKEN --job-id ID --apply`. Recheck the
   candidate under the existing batch claim lock so an active submission
   retains ownership. Keep scheduler calls and manifest reads outside the
   SQLite write transaction. Recheck the entire batch in one transaction and
   attach the allocation ID or its element IDs to the unchanged attempts
   atomically. Record the adoption and its evidence. A repeated apply for the
   same allocation is a no-op. A stale selection, different ID or conflicting
   recovery decision leaves the saved state intact. Treat adoption and
   `--fail-attempt` as separate operator decisions.
4. **Reconcile the adopted allocation.** Use the saved cluster identity for
   later queries and cancellation. If cancellation is already requested or
   races with adoption, commit the job IDs and route termination through the
   existing cancellation path. Keep adoption separate from launching more
   work. Ordinary reconciliation settles the attempts from terminal scheduler
   evidence, receipts and output verification. Missing acknowledgement,
   accounting or receipt evidence never triggers resubmission.
5. **Verify and document.** Use simulated Slurm and actual wrapper scripts.
   Cover loss of acknowledgement and a crash before saving it, singleton and
   array adoption, split live and historical records, delayed evidence,
   mismatched identity or index maps, stale previews, repeated apply,
   concurrent submission and recovery, and cancellation during adoption.
   Assert preview leaves SQLite and shared files untouched, adoption preserves
   the frozen mapping, and the original batch is submitted only once. Update
   CLI and recovery guides with preview, apply and unresolved examples. Keep
   isolated and real-site results separate. Real submissions and cancellations
   require an authorised cluster, account and partition.

### 2. Gate 5 timeout and signal verification

- [ ] Verify external scheduler signals and receipt publication on an
  authorised partition. Measure startup delay and assess allocation deadlines
  when calculating the payload budget.

### 3. Layered specification configuration and interpolation

Add reusable configuration values to YAML specifications. A workflow file and
files containing only settings must all use the existing ordered YAML layer
mechanism; no separate config-file option is needed. For example,
`conduct workflow.yaml quick.yaml` and `conduct workflow.yaml fidelity.yaml`
select different values for the same workflow.

Deliver this in phases so each phase has a usable, verified contract:

1. **Structural configuration — implemented.** Merge `cfg` layers and render a
   restricted scalar-reference language at load time. Preserve scalar type,
   field and config-leaf file origins, and existing relative-path behaviour.
   Reject unresolved markers before a run or preview. YAML-only and
   Python-base specs use the same renderer. Values are fixed for the run. See
   [phase 1 evidence](history/configuration-phase-1.md).
2. **Explicit inputs and preview — implemented.** Named `{$env: NAME}` values
   are captured on the submission host at load time. Dry runs and run snapshots
   include the effective `cfg` and field-to-config-key references. Existing
   `load_spec` calls and JSON fields remain compatible. See
   [phase 2 evidence](history/configuration-phase-2.md).
3. **Attempt binding.** Permit only selected task-local fields to be rebound
   after a committed claim. Persist the exact per-attempt payload before staging
   or submission. Retry, reconciliation and mediation consume that frozen
   payload. Add recovery and cancellation tests before enabling this phase.
4. **Integrated verification.** Check local and simulated Slurm execution,
   Python/YAML equivalence, docs, the Python version matrix and the installed
   wheel. Keep real-cluster work separate and authorised.

#### Define the contract

- [ ] Separate structural binding from attempt binding. Resolve values that
  determine the workflow tree, scheduler profile, admission policy, output
  contract or run database before creating the run snapshot. Resolve permitted
  task-local values, starting with Bash commands, separately for each attempt
  after its claim and before staging or script generation. Freeze the resulting
  payload and the effective values for that attempt before external effects.
  The `mediate` command consumes a receipt after Bash exits; it must use the
  frozen attempt, never render again or read current configuration.
- [ ] Define which additional task-local fields can safely bind per attempt,
  including input sources and working paths, without changing dependencies,
  output verification or Slurm array grouping. Reject late placeholders in
  unsupported fields with a clear error. Keep the workflow snapshot and legacy
  read, resume and recovery paths valid.

#### Inputs, provenance and compatibility

- [ ] Capture task-local named environment inputs once per attempt on the
  submission host, after the claim. Never defer substitution to compute nodes.
  Keep the selected YAML profile files fixed for a run. If profile re-reading
  is supported, make it opt-in and constrain changes to late-bound fields.
  A changed file must never silently change structure or frozen attempts.
- [ ] Keep `--python FILE:OBJECT` as an optional base definition without
  re-executing the Python file during attempt binding.
- [ ] Save exact rendered commands and dynamic inputs with each attempt, so
  retry, reconciliation and mediation use the same values. Make `--dry-run`
  show a provisional payload, clearly marking values that will be recaptured
  per attempt. Keep legacy read, resume and recovery paths valid.

#### Verification and delivery

- [ ] Add loader and CLI regression tests for structural versus late-bound
  fields, nested workflows, suites and parameter spaces.
- [ ] Test two attempts with changed explicit environment inputs: each uses its
  own frozen payload, while duplicate callbacks and recovery do not recapture
  or re-render it. Verify cancellation and interrupted preparation cannot
  launch a payload without a committed attempt claim and frozen values.
- [ ] Verify dry runs, local execution and simulated Slurm scripts use the same
  rendered values; no live scheduler is required. Test Bash quoting with actual
  temporary-directory scripts. Compare equivalent Python and YAML definitions.
- [ ] Document environment limitations and provisional attempt payloads once
  implemented. Run the Python 3.12–3.14 nox matrix and a wheel installation
  check for the final change.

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

Step archive profiles support [include and exclude globs](history/archives.md#filter-verified-outputs).
Step archives and result exports support [gzip TAR publication and metadata
settings](history/archives.md#archive-format-and-metadata).

#### Standalone archive utility

- [ ] **Create and preview.** Add an archive CLI entry point for an existing
  run's verified step attempt and preserve `archive-result` for stored results.
  Share selection, compression and metadata settings with workflow profiles.
  Add `--dry-run` to report selected and excluded paths, unmatched patterns,
  destination, compression and requested metadata. Report empty selections
  and conflicts. A dry run creates no archive or job and leaves the source
  run and result store untouched.
- [ ] **List, inspect and verify.** List archives for a run or result and show
  provenance, relative paths, format and recorded digests. Support independent
  verification of either archive format after the source run is gone. Provide
  machine-readable output and distinct failure reporting for missing, corrupt
  and unsupported archives.
- [ ] **Submit an archive to Slurm.** Let the archive CLI select a named Slurm
  scheduler profile from the workflow or layered configuration and submit the
  archive as a standalone job. Reuse the scheduled archive worker and freeze
  the source identity, digests, archive settings and effective scheduler
  options before submission. Show the effective job options and destination
  in `--dry-run` without calling Slurm. On submission, report the job ID and
  provide a status path that distinguishes submission from verified archive
  publication. Cover failure, cancellation and missing scheduler evidence
  with simulated Slurm before an authorised cluster test.
- [ ] **Restore.** Restore all or selected paths into an explicit destination
  with a preview and clear collision handling. Verify checksums before making
  restored data visible. Reject unsafe paths, links and special files. Keep
  archived owner, group and permission restoration opt-in. Test interrupted
  restores, conflicts, corruption and round trips from both formats.

#### Archive integration and lifecycle

- [ ] Register verified archives as additional result locations. Test reuse and
  forks after relocation without modifying historical runs.
- [ ] Agree ingestion metadata and directory layout with `common-qa`, then
  implement and verify an export helper with an ingestion example.
- [ ] Evaluate additional compression formats against archive size, publication
  and restore cost, and availability on the target systems.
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

## Release verification and operational decisions

- [ ] Run the full locked Python 3.12–3.14 matrix, lint, formatting, type
  checks, strict documentation build and distribution build on the release
  candidate. Ensure GNU `timeout` is available for the payload tests.
- [ ] Verify installed-wheel resume of pre-change local and simulated Slurm
  iterator runs and check SQLite integrity. Exercise packaged migrations in a
  fresh environment.
- [ ] Record the tested dependency and Slurm versions and distinguish
  simulated, isolated and authorised site results in the release evidence.
- [ ] Evaluate backup and restore of the submission-host SQLite database
  together with its run metadata and shared receipts. Document a consistent
  backup boundary and test recovery without launching duplicate work.

## Decisions and lower-priority work

- [ ] Evaluate dependency checks for GNU `timeout` when payload timeouts or
  callback mediation are enabled. Check the execution environment where
  possible and report missing tools clearly. Keep site checks separate from
  local preflight.
- [ ] Evaluate bounded scheduler command retries, preemption, node failures
  and shared-storage outages using operator diagnostics.
- [ ] Validate site-specific accounting plugins, GPU usage, permissions and
  controller formats. Keep missing metrics unknown.
- [ ] Consider optional runtime, source and container provenance after defining
  a site-specific allowlist.

## Deferred delivery

- [ ] **Gate 4** — Runtime dynamic suites, manifest-driven parameter spaces,
  deterministic sampling. Validate
  zero, one, many, invalid and excessive counts, interrupted expansion,
  replay, cancellation and convergence limits. Static suites and Slurm arrays
  are already supported.
- [ ] **PostgreSQL** — Revisit when multi-host database writers are required.
  Run the same persistence tests against both databases when work resumes.

### Automatic Slurm mediation

Site validation belongs to Gate 5. Evaluate fallback mechanisms only if
callback reliability and site policy warrant them.

The [end-of-job callback](history/slurm-mediation.md) hands off to one
temporary worker per run on the host that owns SQLite. The worker can poll
Slurm while local workflow work is in progress. The callback transport and
any compute-node access to `sbatch` still need site testing.

- [ ] Under Gate 5 authorisation, check the site's non-interactive transport,
  hostname, session cleanup after logout, Slurm client environment and
  callback timing. Confirm that the receiver can run under site policy.
- [ ] Evaluate a serial `afterany` job as a fallback for lost callbacks and
  jobs that cannot execute their exit handler. Include arrays, cancellation
  and bounded handling of delayed accounting.
- [ ] If a daemon is useful, reuse the versioned notification and the
  submission-host advancement function. Define authentication, recovery of
  pending checks after restart, backpressure and shutdown. Keep manual
  reconciliation available during outages.

## Gate 4 Iterator

[Definitions and scalar strategies](history/iterator-phase-1.md) and
[recoverable local execution](history/iterator-phase-2.md) are complete.
The [iteration guide](docs/concepts/iteration.md) includes equivalent Python
and YAML workflows, local result selection, recovery and fork boundaries.

[Phase 3a inspection](history/iterator-phase-3a.md) is complete. Dry runs
show the first candidate and task budget. Saved reports include attempt
counts, decision summaries and the selected evaluation.

[Slurm iteration](history/iterator-slurm.md) supports mixed and inherited
schedulers, generated task dispatch, retries and reconciliation using the
existing scheduler configuration. Simulated tests cover arrays and delayed
accounting. Real-site acceptance remains under Gate 5.

- [ ] Verify iteration callbacks and shared paths on an authorised Gate 5
  target with a known account and partition.

### Extend strategies after the first release

- [ ] Add safeguarded Newton–Raphson with a declared derivative measurement,
  bounds and explicit fallback or failure for unusable derivatives or steps.
  Count any finite-difference probes against the evaluation budget.
- [ ] Extend the strategy contract to multiple variables, objectives and
  constraints. Budget by evaluation, keep stable candidate IDs across
  out-of-order finishes and test partial batch failures. Record adapter
  version, seed and state. Keep external dependencies optional.
- [ ] Prototype a [pymoo ask/tell adapter](https://pymoo.org/algorithms/usage.html)
  that maps a population to independent bodies and restores proposal order
  before returning results. Compare a seeded run with direct evaluation.
- [ ] Prototype a [Dakota analysis driver](https://dakota.sandia.gov/2024/11/14/dakota-6-21/)
  translating its parameter and result files to the same body contract.
  Let Dakota request evaluations and own termination in this mode. Verify
  the file mapping and failure propagation against a small reference problem.
