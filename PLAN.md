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
The [CLI presentation update](history/cli-presentation.md) uses Rich Click
throughout the command tree.
The documentation groups concepts and recipes by topic, with separate
Python, YAML and CLI references. The README provides a single local demo.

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

### 2. Graceful timeout and signals

- [ ] Verify external scheduler signals and receipt publication on an
  authorised partition. Measure startup delay and assess allocation deadlines
  when calculating the payload budget.

### 3. Additional result stores and archiving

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

### 4. Shared task directories

- [ ] Define stable occurrence references, ordering, ownership, staging and
  cleanup. Reject concurrent writers and ambiguous references.
- [ ] Test nested groups, conflicting paths, restart and fork behaviour.

### 5. Layered specification configuration and interpolation

Add reusable configuration values to YAML specifications. A workflow file and
files containing only settings must all use the existing ordered YAML layer
mechanism; no separate config-file option is needed. For example,
`conduct workflow.yaml quick.yaml` and `conduct workflow.yaml fidelity.yaml`
select different values for the same workflow. This is proposed behaviour;
the current loader rejects `cfg` as an unknown top-level section.

#### Define the contract

- [ ] Accept a top-level `cfg` mapping in any YAML layer. Merge it recursively
  using the existing layer rules: later scalars win, lists replace, incompatible
  types fail and `$remove` removes an existing key. Require exactly one final
  workflow, suite or parameter-space root across the merged layers. Test
  settings-only files before and after the workflow file.
- [ ] Support `{{ cfg.name }}` and dotted mapping paths in string values. A
  string consisting of one reference retains the referenced scalar type; an
  embedded reference produces a string. Define and test escaping literal
  `{{ ... }}`. Reject missing keys, unsupported expressions and non-scalar
  embedded values with the field location and declaring file. Bound traversal
  depth and output size; reject cycles if config values may refer to one another.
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
- [ ] Keep the first release deliberately smaller than full Jinja: no loops,
  conditionals, function calls, general filters, object attributes or arbitrary
  Python evaluation. Permit only the explicit shell-quoting operation below.
  Choose a parser or template dependency that enforces this syntax rather than
  merely documenting restrictions. Preserve existing YAML anchors and named
  task, workflow, scheduler and archive references.
- [ ] Specify shell quoting. Interpolation into `commands` is textual and must
  not silently claim to be shell-safe; provide an explicit quoting operation
  for values used as one Bash argument, and document intentional raw insertion
  for command fragments. Test spaces, quotes, dollar signs and newlines.
- [ ] Decide and document relative-path semantics when a path field and its
  `cfg` value come from different files. Keep existing per-declaration path
  rebasing for untemplated specs, and test input sources, suite directories,
  database paths and command strings separately.

#### Inputs, provenance and compatibility

- [ ] Do not expose `os`, `sys` or the full process environment as template
  objects. Add an explicit environment-value form for `cfg` (named variables
  only), fail on unset variables and capture task-local values once per attempt
  on the submission host. Structural values are captured when the run is
  created. Never defer substitution to compute nodes. Document that
  substituted values appear in previews, scripts and saved run data, so this
  facility is not for secrets. Keep environment input optional for fully
  file-based specs.
- [ ] Keep the selected YAML profile files fixed for a run and snapshot their
  merged `cfg` values. Decide explicitly whether re-reading a profile for a
  later attempt is needed; if supported, make it opt-in and constrain changes
  to late-bound fields. A changed file must never silently change structure or
  previously frozen attempts.
- [ ] Keep `--python FILE:OBJECT` as an optional base definition. Apply YAML
  `cfg` layers to it using the same rules, without re-executing the Python file
  during attempt binding. Reject unresolved template markers before execution.
- [ ] Preserve origins for rendered fields and record which config key supplied
  each value. Save the exact rendered commands and dynamic inputs with the
  attempt, so retry, reconciliation and mediation use the same values. Make
  `--dry-run` show the currently effective configuration and a provisional
  payload, clearly marking values that will be recaptured per attempt. Keep
  existing JSON fields stable. Ensure ordinary specs without `cfg` resolve
  exactly as before and old run snapshots remain readable.
- [ ] Decide whether `cfg` may reference other `cfg` keys. If supported, define
  deterministic resolution and cycle errors; if not, reject nested references
  clearly. Keep this decision consistent across YAML-only and Python-base specs.

#### Verification and delivery

- [ ] Add loader and CLI regression tests for layer order, nested overrides,
  removal, typed and embedded references, literal escaping, invalid syntax,
  missing values, applicable cycle errors, environment capture and origin
  reporting. Cover structural versus late-bound fields, nested workflows,
  suites and parameter spaces plus relative paths in different directories.
- [ ] Test two attempts with changed explicit environment inputs: each uses its
  own frozen payload, while duplicate callbacks and recovery do not recapture
  or re-render it. Verify cancellation and interrupted preparation cannot
  launch a payload without a committed attempt claim and frozen values.
- [ ] Verify dry runs, local execution and simulated Slurm scripts use the same
  rendered values; no live scheduler is required. Test Bash quoting with actual
  temporary-directory scripts. Compare equivalent Python and YAML definitions.
- [ ] Document the syntax, profile-file examples, quoting rules, environment
  limitations and preview output in the CLI and YAML guides. Add one cookbook
  pattern with matching Python and YAML tabs. Update README usage, then run
  pytest, Ruff, ty, strict MkDocs, the Python 3.12–3.14 nox matrix and a wheel
  installation check as relevant to the final change.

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
