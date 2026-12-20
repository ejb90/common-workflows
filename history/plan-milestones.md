# Historical design and delivery record

This is the plan as recorded on 2026-12-20, retained for design rationale, milestone detail and verification evidence. Status and priorities here describe that snapshot. See the [current plan](../PLAN.md) for remaining work. Local simulation, isolated Slurm and real-site acceptance are separate levels of evidence.

**Current status** — Gates 1–3 are implemented for Python 3.12–3.14.
[Static suite phases 1–4](#static-suites-and-database-configuration) are complete.
Python and [YAML](../examples/suite.yaml) can run a parallel suite with a
configurable SQLite location. The [CLI](../docs/cli.md#select-models) can filter
models and preview selections before launch. The [Examples](../docs/examples/cookbook.md)
section has 18 recipes, including six for suites.

**Parametrisation** — [Phases 1–3](#parametrisation-and-parameter-spaces)
are complete. Define a static grid in [Python or YAML](../docs/examples/cookbook/grid.md),
apply YAML overrides and preview the resulting combinations. Manifest-driven
axes remain deferred to phase 4.

**Project gates** — Gate 4 covers runtime expansion and remains deferred, as
does PostgreSQL. Gate 5 has passed simulated and isolated single-node Slurm
checks. [Site acceptance](#cluster-acceptance-still-required) remains open.

## Ranked next work

Priorities 1–3 are implemented. See [diagnostics and serialised reports](#diagnostics-and-serialised-reports) for coverage and remaining site checks. The next scheduler priority is recovery after a lost submission acknowledgement. Use the [isolated test environment](../integration/slurm/README.md) for scheduler changes.

| Rank | Feature or milestone | Why now and how to verify it |
| --- | --- | --- |
| 1 ✓ | Failure and waiting reports | Explain the first actionable cause in terminal output and a matching typed Python report. Show affected steps and usable log paths even offline. |
| 2 ✓ | Structured attempt evidence and export | Record phase, reason, checks, timing and provenance. Round-trip versioned JSON and replay ordered events. Verify legacy runs and export failure handling. |
| 3 ✓ | Slurm diagnosis and accounting | Explain pending jobs and missing evidence. Distinguish requests, allocations and measured usage. Test array identity, conflicting exits, delayed step records and unsupported fields. |
| 4 | Recovery after a lost submission acknowledgement | A job can be running while the database has only its batch token. Preview candidate matches, then adopt a unique verified allocation on explicit apply. Test zero, multiple and wrong-owner matches, cancellation during recovery and repeated apply without resubmission. |
| 5 (partial) | Graceful timeout and signal handling | Local Bash tests cover cooperative and forced exits. Simulated Slurm tests cover the reporting reserve and timeout receipt with scheduler evidence. External scheduler signals and receipt publication on an authorised partition remain open. |
| 6 | Multiple attempts per occurrence | Each step currently holds one attempt. Preserve earlier attempts and their diagnostics before enabling retries. Test stale receipts, attempt selection and legacy recovery. |
| 7 | Selective retry of failed array elements | Avoid rerunning successful simulations. Use fresh attempts and workspaces, preserve the original map and verify that late receipts cannot release a second reduction. |
| 8 | Verified simulation results and restart inputs | Allow a later run to consume a named, checksummed result. Prove reuse across runs first, then add recoverable archive relocation and test interrupted copies. |
| 9 ✓ | Richer output checks for large files | Multi-string rules, size ranges and tail searches are implemented. Verification records failed checks independently of the shell result. |
| 10 | Staging controls and shared working directories | Define ownership, write isolation and fork behaviour before relaxing path restrictions. Reject concurrent writers and changes through external links. |

### Additional requested items

- [x] Provide a local Nox command for the Python 3.12–3.14 pytest matrix.
  Run each version in its own environment with dependencies from `uv.lock`.
  Verified all three sessions in parallel and a filtered Python 3.12 run.
- [ ] Decide whether to add an optional submission-host monitor for polling and reconciliation. The current design uses explicit `reconcile`; a monitor needs a lifecycle, scheduling policy and shutdown/restart behavior. Define how it handles ambiguous submissions and cancellation.
- [ ] Evaluate a scheduler for the monitor. If monitoring itself runs under Slurm, define what happens when it is preempted or requeued and whether a gap in monitoring affects correctness. Receipts and reconciliation must remain authoritative across gaps.
- [x] Support input destination renaming with the explicit `destination` mapping in Python and YAML.
- [x] Expand external input globs in source-path order. Reject empty matches, unsafe paths and destination conflicts.
- [x] Resolve external source templates and wildcard matches at staging time. Allow reusable steps to select files by their resolved path or occurrence address in Python 3.12 and YAML.
- [x] Accept optional native t-strings for path fields on Python 3.14 and newer. Render and validate concrete paths before snapshotting and keep plain path support on earlier Python versions and in YAML.
- [x] Support configurable permissions, owner and group for staged input copies.
- [x] Support explicit `mtime` comparisons and ANY/ALL matching across multiple required output strings.
- [x] Workflows inherit the same `path`, `inputs` and `outputs` fields as tasks through the shared Step model.
- [x] Extend `viz` with configurable columns, Boolean filters and clearer compact submission previews. See [visualisation controls](#visualisation-controls).
- [ ] Add an archiver helper and archiving sub-package for step outputs intended for later `common-qa` ingestion. See [output archiving](#output-archiving).
- [x] Debug logging is available with `-vv`; review whether a named debug mode is still needed.
- [x] Add an optional per-task payload timeout, expressed as a fixed duration or a reserve before the configured wallclock. Send TERM, escalate to KILL after a grace period and publish the timeout result through the existing receipt path.
  Verified with local Bash and a simulated Slurm client running the generated Bash wrapper. See [payload timeout configuration](../docs/cli.md#limit-time-spent-in-task-commands).

The isolated Slurm environment has passed locally. Keep [authorised site checks](#slurm-verification-plan) separate. Requeue depends on checkpoint semantics and execution history. PostgreSQL and dynamic expansion remain deferred.

## Static suites and database configuration

A [`Suite`](../src/common_workflows/suite.py) is a parallel `Workflow` with one
child per selected model. The runner expands it before launch and uses the
ordinary workflow engine, mediation and recovery paths. One run owns the tree.

### 1. Run database

- [x] Support [`Database`](../docs/concepts/database.md) on the root workflow or
  suite. A `conduct(database=...)` or `--database` override takes precedence.
  Default to `run.sqlite` in the run directory. Resolve relative YAML paths
  against the declaring layer and Python or CLI paths against the working directory.
- [x] Store the absolute path and expected run ID in `.database.json` for a
  custom location. Reopen by run directory for callbacks, inspection, diagnostics,
  recovery and forks. Protect existing files, prior runs and shared Slurm
  workspaces. Keep SQLite local to the submission host.

### 2. Discovery and selection

- [x] [Discover models](../src/common_workflows/discovery.py) in search-root order
  and lexical child order. Stop at each `model.yaml`. The root is depth zero,
  `max_depth` defaults to five and `None` allows unlimited depth. Support
  exclusion globs, skip linked directories by default and deduplicate physical
  directories when following links.
- [x] Match any exact top-level `name`. Search remaining YAML keys and scalar
  values recursively by case-insensitive substring. Default to all keywords
  and both populated groups. Support `and` or `or` through `keyword_logic` and
  `filter_logic`. Reject invalid model definitions, duplicate selected names
  and empty selections before creating a run.

### 3. Suite construction and model inputs

- [x] Provide [`discover()`, `select()` and `build()`](../docs/reference/index.md#run-a-suite-of-models).
  Build once in place with `suite.build()` followed by `conduct(suite)`, or let
  resolution build the suite automatically, including inside another workflow.
- [x] Give each model an isolated workspace and stable address. Rebase internal
  producers, inherit scheduler settings and preserve file contracts. Default to
  `mode="parallel"`, `success="all"` and `failure="continue"`.
- [x] Copy the model directory to `inputs/` by default. Explicit inputs replace
  that copy and stage `model.yaml` at the model root. Resolve relative sources
  beside the definition and support absolute globs, copies and links. Export
  `CW_MODEL_NAME` and `CW_MODEL_INPUTS` for descendant Bash and Slurm tasks.
- [x] Snapshot selected names, keys, paths, criteria, model file digests and
  expanded steps. Resume uses the saved selection. Existing input verification
  still requires the original sources to remain available and unchanged.

### 4. Specification, CLI and verification

- [x] Accept repeatable `conduct --spec FILE` layers and retain positional files.
- [x] Organise [Examples](../docs/examples/cookbook.md) into workflow structure,
  model suites, files and execution policies, and run history and recovery.
  Test nested navigation and compare Python examples with resolved YAML
  workflows.
- [x] Accept exactly one `suite:` or `workflow:` root after merging layers.
  Support inline suites, reusable `suites`, named workflow templates and
  search directories relative to the declaring layer.
- [x] Extend `conduct` with repeatable `--name` and `--keyword`, plus
  `--keyword-logic` and `--filter-logic`. Each explicit list replaces its YAML
  counterpart in every suite used by the run.
- [x] Show selected names, directories and counts with `--list-models`.
  Include selections and expanded step addresses in `--dry-run`. Verify that
  both previews leave run directories, databases and schedulers untouched.
- [x] [Test](../tests/test_suite_spec.py) layered overrides, invalid roots,
  nested references and Python/YAML equivalence. Convert the six
  [suite recipes](../docs/examples/cookbook.md#model-suites) to native YAML
  and update the CLI guide and README.

### Verification evidence

- Phase 4 passed the full Nox matrix with 362 passes and two skips each on
  Python 3.12 and 3.13, and 364 passes on 3.14. This includes 14 new
  specification and CLI cases. Ruff, mypy and strict MkDocs passed.
- A fresh wheel installation ran all six native YAML recipes with local Bash.
  The nested study paused after the suite and resumed to produce `500`.
  The bundled suite selected two production models in both previews.
  A filtered run wrote `400` and applied the packaged SQLite migrations
  to a custom database. The Slurm preview ran offline.

- The full Nox matrix after the Python suite implementation passed with 339
  tests and two skips each on Python 3.12 and 3.13, and 341 passes on 3.14.
  This included all 21 [suite cases](../tests/test_suite.py) and the
  [database tests](../tests/test_database.py). Local Bash and simulated Slurm
  covered isolation, dependencies, admission, cancellation and recovery.
- A fresh wheel installation verified packaged migrations, nested suites,
  requested and rounded Slurm times, and local pause and resume. A new
  duplicate model did not change the saved selection. Missing original inputs
  blocked verification. No live scheduler was used for this work.
- After the examples expansion, all 33 [documentation](../tests/test_docs.py)
  and [example](../tests/test_examples.py) checks passed. The strict MkDocs build
  and Ruff checks passed. The database and fork CLI recipes also ran locally.

## Architecture decisions

| Question | Recommendation | Consequence |
| --- | --- | --- |
| Should jobs share a database? | Keep one local SQLite database per run on the submission host. | Compute nodes use shared files only. Revisit PostgreSQL if several hosts must write directly. |
| Can a job mediate its own completion? | Local Bash wrappers invoke `mediate`. Slurm jobs publish receipts for the submission host. | Run `reconcile --apply` on that host to verify results and release successors. Unattended progression needs an independent trigger. |
| Can we avoid a fixed DAG? | Yes. Each step has one parent. Serial order and parallel joins express all scheduling dependencies. | No arbitrary cross-branch waits. Group dependent work into stages or reconsider the model if that becomes limiting. |
| How can we validate a growing tree? | Validate templates before launch and each concrete expansion before admitting any of its children. | Discovering invalid data at runtime fails the enclosing step with a precise diagnostic. |
| What if a task discovers N more tasks? | Follow it with a suite driven by a validated, immutable result manifest. | A repeated callback reconstructs the same children even if the original file changes. |

The key invariant is that **only a committed decision can release work**. A job reports its own result. The mediator evaluates the affected ancestors and records what may run next. A scheduler adapter carries out those decisions. No process needs to poll siblings while holding an allocation.

## From specification to run

The design below includes future capabilities. The [delivery gates](#delivery-and-acceptance-gates) and [pilot checklist](#gate-5-verification-status) track implementation and evidence.

Python is the primary interface. The public package exports `conduct`, `Task`, `Workflow`, `Suite`, `Model`, `Database`, file contracts and scheduler types. Calling conduct validates and snapshots the specification, creates a run and returns a handle with its ID and location. Local execution can wait for completion. Batch submission returns after the initial handoff. Callbacks load the snapshot and never re-execute the user's Python entry point.

Separate reusable definitions from step occurrences and attempts. A definition can be reused in two branches. Each placement gets a distinct occurrence ID and stable address built from parent and child keys. Names are display labels and may repeat. Require explicit keys where names collide and use the address for restart selection. Planned retries will create new attempt IDs under the same occurrence.

| Concept | Responsibilities |
| --- | --- |
| Step | Abstract base with name, ID, path, commands, inputs, outputs and optional scheduler. Resolve relative paths against the parent directory. Default to a distinct directory per occurrence and isolate retries. |
| Task | Executable leaf. Stage inputs, execute the ordered commands in one shell session, verify outputs and report the result. |
| Workflow | Ordered list of child tasks or workflows, mode, success rule and failure policy. Stage shared inputs once on entry and check declared outputs on exit. Inherit scheduler defaults down the tree. Represent workflow commands as explicit setup or teardown tasks so failures are visible. |
| Suite | Select models before launch and instantiate one copy of a workflow per model. Use ordinary parallel admission and join rules. |
| Model | Identify an input directory by its `model.yaml` name, metadata, digest and optional external inputs. |
| Database | Configure the SQLite file for the entire run on the submission host. |
| Scheduler | Named execution profile, resource request and adapter for validation, rendering, submission, inspection and cancellation. Keep shell choice separate so Slurm can run Bash. |
| Mediator | Apply an event to persisted state, decide which siblings are eligible and propagate completion up the parent chain. Keep filesystem and scheduler calls outside this decision. |

Run staging and verification that require filesystem access as recorded actions with their own results. A parent waits for successful staging before releasing children and for final checks before reporting success. A failed setup or required output check fails its own step regardless of child thresholds.

**File contracts.** Inputs specify a source, destination and copy or link mode. Require a completed producer or an external source. Check that a declared producer is guaranteed to finish before the consumer starts. Reject sibling dependencies inside a parallel group. Restrict writes to the run workspace, detect conflicting destinations and prevent writes through symlinks outside it. Payloads must treat linked inputs as read-only. A symbolic link does not enforce this. Outputs can require existence, type, minimum size, text content, or a modification time relative to a recorded baseline. Prefer fresh attempt directories over timestamps alone. Retain the failed check, observed value and log paths.

### YAML composition

Use a safe YAML loader with duplicate-key rejection and Pydantic v2 models shared with Python. Accept named schedulers, tasks, workflows and suites with one workflow, suite or parameter space root. Resolve references after merging files in CLI order. Require a backend in the profile or a site default so a resource request cannot silently run on the login host.

- Merge mappings recursively. Later scalar values win. Replace entire lists, including commands and child order. Reject incompatible types and ambiguous nulls. Use an explicit removal operation for inherited optional keys.
- Resolve source paths relative to the declaring file, preserving file and key provenance through overrides. Show the effective specification and origins in dry-run output.
- Reject unknown fields, missing or ambiguous references, recursive definitions, invalid resources, empty static groups and unsafe paths. Bound nesting, aliases, expansion size and total run size. Validate even unselected templates for structural errors.
- Native YAML helper support should allow only registered helpers and checks. Disallow arbitrary imports and evaluated expressions. Shell commands still make a workflow trusted executable input. Warn before users run third-party specifications. Store secret references only.

Persist the resolved, versioned specification, digest, relevant package and adapter versions, defaults and generated parameters. Require named, versioned providers for deferred Python logic that must run on another node. Reject unresolved closures during validation.

## Execution semantics

Ordinary workflows default to serial, ALL and stop on failure. Suites default to parallel, ALL and continue on failure. A serial group releases one child at a time. A parallel group makes all eligible children ready together, subject to concurrency limits and available resources. Parallel execution promises eligibility, not simultaneous start.

Treat success as the number of **successful direct children** required after the group settles. Keep this independent of what happens immediately after a failure.

| Rule | When all children have settled |
| --- | --- |
| ALL | Every child succeeded. |
| ONE | At least one succeeded. Other failures remain visible. |
| NONE | No successes required. Record failures and show a warning even if the group passes. |

With **stop**, the first failed child closes admission for that group, marks unstarted children skipped and lets already submitted work settle. The group fails even if its threshold was reached. Its parent applies its own policy. With **continue**, serial execution advances after failure and parallel execution drains normally. Use continue with ONE or NONE for best-effort work. Flag combinations where stop defeats a permissive threshold. Explicit cancellation overrides thresholds, blocks new work and requests cancellation of active jobs. Keep cancellation pending until confirmed.

Track waiting, ready, submitting, submitted, running and terminal outcomes separately. Terminal outcomes are succeeded, failed, cancelled and skipped. Record unresolved submission or completion as requiring reconciliation. A paused run retains its position. Neither uncertainty nor pause counts as success. Preserve exit status, signal, scheduler evidence and validation outcome separately.

### Mediation and concurrent writers

Use SQLAlchemy 2, Alembic migrations and a small repository interface. Store runs, occurrences, attempts, events, expansion records, artifact metadata and pending actions. Index parent and ordinal, run and state, and scheduler identifiers. Enforce unique child keys per parent, attempt numbers per occurrence, event identities and action keys per logical submission.

1. Conduct creates the root and sends an entry event. The same transition rules apply at the root and at every nested workflow.
2. On callback, authenticate the run context and identify the occurrence and attempt. Acquire a short write transaction for the run. Ignore duplicate events and stale attempts, retaining conflicting evidence for inspection. Accept a fast completion even if the submitter has yet to save the scheduler ID.
3. Record the result. For a serial parent release the next eligible child. For a parallel parent update its counts and fill available slots. If the parent has settled, apply its checks and success policy and repeat at its parent. Stop at an unfinished group or the root.
4. Commit state changes and uniquely keyed pending actions together. Claim actions under a short lease, recheck admission and dispatch outside the transaction. Save scheduler receipts in a separate transaction. Drain outstanding actions before the mediator exits or leave them available for recovery.

For SQLite use local disk, WAL, short immediate write transactions, a busy timeout and bounded retries with jitter. SQLite [documents the same-host restriction for WAL](https://sqlite.org/wal.html). For PostgreSQL use a run-row lock for decisions and atomic claims for dispatch. This serialises decisions within one run while allowing independent runs to progress. Benchmark large fan-ins before introducing finer locks. Keep logs, file scans and scheduler calls out of the lock.

**Example walk-throughs**

- In a serial mesh then solve run, mesh success makes solve ready. Mesh failure under the default policy skips solve and fails the root.
- In a serial root containing preparation then solve, preparation contains two parallel tasks. The first completion leaves preparation open. The last completion closes preparation and releases solve at the root. Concurrent callbacks contend for the same run lock. Only one solve action can be recorded.
- If preparation has required outputs, the last child releases a verification action instead. Its successful result resumes the same ancestor walk.

### Dispatch and recovery

Render a Bash payload per attempt and one Slurm wrapper per batch. Quote generated arguments, keep user commands intact and preserve shell state between commands. Stage inputs on the submission host before launch. Install an exit handler before executing the payload, capture the original exit code and publish the receipt atomically. Only local wrappers invoke `common-workflows mediate`. Keep wrapper bookkeeping separate from the payload shell. A callback failure must remain visible without overwriting the payload result. Reserve wallclock time for reporting where practical.

[Slurm submission](https://slurm.schedmd.com/sbatch.html) acknowledges acceptance before execution. A database commit and an external submission cannot be atomic. Guarantee one logical action and make repeated reports safe. Do not promise exactly-once execution of arbitrary commands.

| Interruption | Recovery |
| --- | --- |
| Callback lost, node lost or job killed | Reconcile result files and scheduler status or accounting. Verify required outputs before success. Missing evidence leaves the attempt unresolved. |
| Mediator exits after commit | Another invocation drains outstanding actions. Reclaim expired claims only when dispatch is known not to have started. |
| Submission may have succeeded but receipt is missing | Search by stable attempt token, adopt a unique matching job and hold ambiguous cases for operator review. Never blindly resubmit. |
| Database temporarily unavailable | Retry with a bound, retain the result file and replay it later. Show the affected attempt in recovery diagnostics. |
| Cancellation races with submission | Block new claims, record any late receipt and request cancellation of that job. Ignore late results for progression. |

Provide a one-shot reconcile command with preview and apply modes. If compute nodes cannot submit, let a site-approved process on a submission host drain actions periodically or on demand. If they cannot reach the database, collect atomic result files on shared storage from that host. Validate the chosen deployment mode before launch. A fully isolated node cannot autonomously advance the workflow.

## Dynamic work and restart

The implemented [static suite](#static-suites-and-database-configuration) discovers models before launch. **Dynamic suites** would expand a template from a manifest produced during a run. **Parametrisation** binds typed choices from static grids to inputs, command arguments and resources. Seeded sampling remains planned. **Iterator** admits one iteration at a time, records the result and stopping decision, then stops or creates the next child. Require a positive maximum and a declared outcome on exhaustion, defaulting to failure if convergence was required.

The proposed Gate 4 protocol for a discovery task followed by a dynamic suite is below.

1. Discovery publishes a versioned manifest with stable item keys and parameters, or a count for indexed work. Declare the manifest as a required output.
2. Read it once into a durable snapshot. Check schema, uniqueness, size, allowed fields, paths, resources and remaining run budget. Reject negative counts. Require explicit permission for zero items, then apply the threshold to the empty set.
3. Persist the digest, expected count and expansion identity against the parent and producer attempt. Insert validated children in deterministic order. For large suites use resumable batches and keep admission closed until the expansion is sealed.
4. Release children within the concurrency limit. An open expansion cannot settle even if all currently visible children have finished. Replays use the stored snapshot. A different digest for the same expansion is a conflict.
5. Join using the normal workflow rules. A following reduction receives the recorded output locations and outcomes, including failures when continue was selected.

**Starting and stopping at a step.** Select a prior run and an unambiguous occurrence address. Fork a new run with a provenance link. Reuse only successful prerequisites whose resolved definitions, inputs and artifacts still match. Revalidate outputs and reject missing evidence with a list of prerequisites to rerun. Regenerate downstream expansions when their producer changes. Never edit the historical run.

For a stop-after boundary, finish the selected subtree and pause before releasing successors. In parallel groups select the whole group as the boundary or reject an ambiguous partial selection. Resume from the saved state after checking compatibility. Distinguish a deliberate pause from cancellation and from retrying a failed attempt.

### Parametrisation and parameter spaces

**Implemented in Python.** Use
`Parametrisation(values=[1, 2, 3]).expand(task, name="seed")`
to produce three ordinary tasks for a workflow. Each task
exports `CW_PARAM_SEED` and has its own key and workspace. Keyed records
can bind several fields together, such as an input source and CPU count.
The workflow snapshot contains the expanded tasks and their shell exports.

Use [`ParameterSpace`](../docs/reference/index.md#run-a-parameter-grid) for a
fixed grid. Each combination has a one-based key (`case-1`, `case-2`, …).
The snapshot keeps ordered axis names and typed choices per combination.
When the template is a workflow, use relative step keys to target a field,
for example `{"prepare/solve:inputs.0.source": "mesh"}`.

**Planned.** Use the same expansion rules
when a preceding step supplies values during mediation. Seeded sampling and
iterative stopping are separate work.

#### Two public concepts

- A **`Parametrisation`** describes one named axis of variation. It supplies
  an ordered sequence of typed choices and binds each choice to one or more
  fields of a step. Applied alone to a task, N choices produce N tasks.
  Keep related changes together in one choice, for example a mesh file and
  its matching resource request. This avoids pairing a file with the wrong
  request.
- A **`ParameterSpace`** extends `Workflow`. It owns one template (`Task` or
  `Workflow`) and M parametrisations. Each direct child is an independent
  copy of the template with one choice from every axis. A one-axis space
  is the simple N-task case. A workflow template keeps its internal order,
  dependencies and file contracts for each combination.

Use the Cartesian product in declared axis order, with the last axis varying
fastest. For meshes `[coarse, fine]` and seeds `[1, 2, 3]`, the six children
are `(coarse, 1)`, `(coarse, 2)`, `(coarse, 3)`, `(fine, 1)`, `(fine, 2)`
and `(fine, 3)`. A downstream reduction can read the saved mapping from
child addresses to choices and outcomes regardless of completion order.

#### Python API, CLI and YAML overrides

Define a space in Python and pass it to `conduct(workflow)`. The CLI
can also load this definition from `study.py`.

```python
from common_workflows import ParameterSpace, Parametrisation, Task

workflow = ParameterSpace(
    name="study",
    template=Task(
        name="solve",
        commands=['solve --mesh "$CW_PARAM_MESH" --seed "$CW_PARAM_SEED"'],
    ),
    axes={
        "mesh": Parametrisation(values=["coarse", "fine"]),
        "seed": Parametrisation(values=[1, 2, 3]),
    },
    max_parallel=2,
)
```

The equivalent `study.yaml` uses the same field names. The loader accepts a
`parameter_space:` root, a nested space in `tasks` and named task or workflow
references for the template. Require exactly one root after merging.

```yaml
parameter_space:
  name: study
  template:
    name: solve
    commands: ['solve --mesh "$CW_PARAM_MESH" --seed "$CW_PARAM_SEED"']
  axes:
    mesh: {values: [coarse, fine]}
    seed: {values: [1, 2, 3]}
  max_parallel: 2
```

Use a second layer, `short.yaml`, to reduce the grid to two children.
Override axes by name so changing the seed list preserves the mesh choices.

```yaml
parameter_space:
  axes:
    seed: {values: [42]}
```

Use `conduct` for either base definition. Both previews below
produce the same ordered combinations and resolved steps.

```sh
common-workflows conduct --python study.py:workflow --spec short.yaml --dry-run
common-workflows conduct --spec study.yaml --spec short.yaml --dry-run
common-workflows conduct --python study.py:workflow --spec short.yaml --directory runs/short
```

- Load a trusted Python definition once on the submission host. Importing
  Python can execute user code, including during preview. Keep launch calls
  behind a main guard. Callbacks and resume use the saved definition.
- Apply YAML layers left to right to the unexpanded definition. Merge mappings,
  replace lists, retain the original position of overridden axes and append new
  axes in declaration order. Track field origins and resolve external paths
  relative to their declaring layer. Validate the merged definition before
  expanding. Reject unknown targets and incompatible overrides.
- Include axis sources, counts, ordered choices, addresses and expanded steps
  in dry-run JSON. Phase 4 will add pending axes with their producers
  and bounds. Never run a producer, create a run or contact Slurm to preview.

#### Binding and expansion rules

1. Start with scalar lists. Allow keyed records for correlated fields, with
   explicit bindings from record fields to template-relative step and field
   names. Support input sources and destinations, workspace paths, output
   paths, command arguments and scheduler resources. Keep values typed until
   validation. Export scalar choices as safely quoted `CW_PARAM_*` variables.
   Never evaluate values as shell code or Python expressions.
2. Reject missing bindings, conflicting writes to a field, duplicate choice
   keys and environment name collisions. Validate concrete paths, producer
   references, resources and outputs using ordinary workflow rules. Give each
   combination a stable key and isolated workspace. Rebase internal producers
   within each copy and retain the full ordered choice record in the snapshot.
3. Require at least one axis. Compute the product of axis lengths before
   allocating children. Include template descendants and surrounding steps in
   the 10,000-step and 32-level limits. Reject empty axes by default. Report
   the offending dimensions and remaining budget before any child starts.
4. Default to parallel execution, all children required and continue on failure,
   as for `Suite`. Apply `max_parallel` to combinations. Reuse normal joins,
   cancellation, pause and recovery. Slurm array eligibility depends on the
   resolved sibling tasks and their profiles.

#### Run-time and mediation-time values

At launch, freeze all known axes after applying overrides. For values that
depend on earlier work, allow an axis to specify a manifest source instead
of `values`. For example, a serial predecessor `study/discover` could publish
`seeds.json` as a required output for the following space.

```yaml
seed:
  from_output: {producer: study/discover, path: seeds.json}
  max_choices: 100
```

Use a versioned data format such as `{"version": 1, "values": [7, 11]}`.
Allow several axes to come from verified outputs, including all axes of a
space. Keep the template and allowed bindings fixed in the submitted spec.
The manifest supplies data only. A static mesh axis of length two combined
with this manifest yields four children.

Follow the Gate 4 protocol above. Wait for every required producer to succeed.
Read and validate manifests outside write transactions. Persist the exact
choices, digests and producer attempts against the space occurrence before
admitting children. Seal the full product before releasing any work. Duplicate
callbacks and interrupted expansion must converge on the same children.
Resume from the snapshot. A fork that changes a producer or an axis must
recompute affected combinations and recheck prerequisites.

#### Delivery and acceptance

- [x] **Single axis.** [Expand a task in Python](../docs/reference/index.md#expand-a-task-with-parameters).
  The [18 regression cases](../tests/test_parametrisation.py) cover one and many
  choices, correlated file and resource bindings, Bash quoting, invalid types,
  unsafe paths and template immutability. A fresh wheel ran two local cases,
  paused and resumed to combine their outputs. Slurm resource checks were offline.
- [x] **Static spaces.** The [13 grid cases](../tests/test_parameter_space.py)
  cover 2 × 3 order, nested dependencies, collisions, empty and excessive
  grids, invalid combinations and snapshot recovery. Local Bash ran the grid
  and simulated Slurm verified admission limits and out-of-order array
  completion. A fresh wheel paused after six two-task workflows and resumed
  to consume the fourth case's output using the saved selection.
- [x] **Interfaces.** The [12 interface cases](../tests/test_parameter_spec.py)
  compare Python and YAML trees, both previews and local runs with layered
  overrides. They check axis provenance, relative input paths, nested grids,
  invalid definitions and offline Slurm preview without run artifacts.
  Nox passed with 409 tests and two skips each on Python 3.12 and 3.13,
  and 411 passes on Python 3.14. Ruff, mypy and strict MkDocs passed.
  A fresh wheel produced identical workflows from both bundled previews
  and ran the two-case override with the packaged SQLite migrations.
- [ ] **Deferred spaces.** Verify mixed and fully manifest-driven grids,
  missing or malformed outputs, changed digests, duplicate callbacks, crashes
  before sealing, cancellation, resume, forks and downstream reductions.

## Scheduler and operator interfaces

Use a local Bash adapter first, then Slurm. Keep Fish rendering and MOAB as later extensions. For local work use a foreground launcher that waits for child processes and passes results through the same mediator. Avoid recursive launcher chains. Validate shared paths, executable availability, environment setup and site permissions during preflight.

Resource factories combine site defaults with explicit values and solve only declared relationships. For a uniform layout, total ranks equal nodes times ranks per node, and cores per node required equal ranks per node times CPUs per rank. Infer a missing term only when uniquely determined and integral. Reject contradictions, nonpositive values, oversubscription and unresolved mandatory fields. Keep memory per node and memory per CPU distinct. Accept positive finite integer or float seconds, timedelta and documented duration strings such as HH:MM:SS or D-HH:MM:SS. Round up to backend resolution, show the effective request and check site limits after rounding.

Use [Slurm arrays](https://slurm.schedmd.com/job_array.html) only for independent children with matching submission profiles. Freeze the index-to-attempt mapping before dispatch. Track individual element results regardless of completion order. Respect site array limits, split oversized batches and fall back to separate jobs for heterogeneous work. Selective retry remains deferred until multiple attempts are supported.

| Click command | Operator experience |
| --- | --- |
| common-workflows conduct | Load ordered YAML files using positional paths or repeated `--spec`. Preview the tree and rendered scripts with `--dry-run`. Launch or fork with optional `--database` and step boundaries. |
| common-workflows mediate | Report an attempt result using the persisted run identity. Print the accepted transition and actions released. |
| common-workflows viz | Show a Rich tree, status table or event timeline, with a JSON view for automation. Include attempts, scheduler IDs, failures and reasons for waiting. |
| common-workflows reconcile | Inspect missing callbacks, ambiguous submissions and pending actions. Apply confirmed repairs and record the evidence. |
| common-workflows diagnose | Inspect run and attempt evidence offline and export structured reports. |
| common-workflows resume and cancel | Continue a paused run or close admission and request cancellation. |

Organise the package under src/common_workflows. Keep step, task and workflow models separate from scheduler adapters, helper expansion, specification reading, persistence, mediation and rendering. Share one transition engine between conduct, callbacks and recovery. CLI and visualisation consume the public services. No daemon module is needed initially.

## Delivery and acceptance gates

- [x] **Gate 1** — Typed definitions, stable addresses, policy combinations, admission limits and nested joins. See `models.py`, `engine.py` and the Hypothesis completion-order tests in `tests/test_engine.py`.
- [x] **Gate 2** — Local Bash execution, staged files, verification, SQLite claims, callbacks and recovery. See `tests/test_local.py` for interrupted dispatch, duplicate callbacks and separate exit and validation evidence.
- [x] **Gate 3** — YAML overlays and origins, checksummed snapshots, pause, resume and forks. See `tests/test_specification.py` and `tests/test_restart.py` for parity, invalid prerequisites and history preservation.
- [ ] **Gate 4** — Runtime expansion remains [deferred](#deferred-delivery). The [static suite checklist](#static-suites-and-database-configuration) tracks pre-launch discovery separately.
- [ ] **Gate 5** — Simulated and isolated tests passed. Hosted CI, site acceptance and scale measurements remain open.

The current store uses step states as durable actions. It commits claims before dispatch and leaves uncertain launches for reconciliation. The lease and multi-attempt model described above is future work. Opening an existing run currently decodes its snapshot without automatically upgrading its schema.

| Project gate | Deliverable | Evidence required before moving on |
| --- | --- | --- |
| 1 | Python 3.12–3.14 packaging, typed models, validation and a pure transition engine. | Run pytest on 3.12, 3.13 and 3.14. Cover nested serial and parallel groups, every policy combination and invalid definitions. Use Hypothesis to permute events and check invariants. |
| 2 | Local Bash, SQLite, file checks, conduct, mediate, viz and recovery. | Run real shell tasks in temporary directories. Race concurrent processes, duplicate callbacks and interrupt dispatch before and after commit. Verify one successor action and preserved exit evidence. |
| 3 | YAML composition, snapshots, pause, fork and restart. | Equivalent Python and YAML inputs produce equivalent resolved trees. Test override provenance, conflicting paths, changed inputs, stale outputs and ambiguous addresses. |
| 4 (deferred) | Dynamic suites, manifest-driven parameter spaces and iteration. | Exercise zero, one, many, invalid and excessive counts, interrupted expansion, deterministic sampling and convergence limits. |
| 5 | Submission-host SQLite, Slurm, site preflight and static arrays. | Simulate scheduler faults, then verify submission, cancellation, timeouts, accounting delays and array mapping on a real test partition before claiming cluster support. |

Static suites expand before execution. Slurm arrays group eligible siblings in the resolved tree. Gate 4 concerns work discovered during execution.

## Diagnostics and serialised reports

**Implemented for new runs.** Use [diagnose](../docs/cli.md#diagnose) offline. Add `-v` for live progress or `-vv` for debugging on stderr. Optional Slurm refresh and file publication are explicit. Recovery decisions remain separate.

### 1. Make existing evidence useful offline

`inspect_run()` and `viz --json` retain their row-oriented format. The typed report combines the saved tree with transitions, file checks and observations. Policy links are inferred and labelled. The freshness baseline is separate from elapsed time.

- [x] Build a shared read-only report for Python, `conduct`, `resume`, `reconcile` and `viz`. Start with saved rows, events, snapshot metadata and known path conventions. No automatic scheduler calls, log reads or file rehashing on inspection. Preserve the existing JSON and Python interfaces while introducing a versioned representation.
- [x] Lead with run status and counts. Group repeated failures by phase and reason. Show each independent cause before propagated failures. Distinguish tolerated child failures under ONE or NONE from a failed run. Report the relevant parent policy, successful and required counts, skipped successors and remaining active work.
- [x] Give a selected occurrence a full-width detail view with copyable address, attempt and job IDs, last observation time, expected and observed values, workspace, payload, stdout, stderr, receipt, array map and scheduler log paths as applicable. Label inferred explanations and unverified paths. Older records may have no recoverable cause.
- [x] Distinguish waiting for a predecessor, admission limit, pause, pending allocation, absent acknowledgement, delayed accounting, missing or invalid receipt, verification and pending cancellation. Suggest a safe next inspection. Never recommend resubmission on uncertain evidence.

Illustrative summary of the local file probe below.

```text
FAILED  study    1 failed task, 1 skipped
  study/prepare    output verification    Bash exit 0
  grid             expected at least 10 bytes, found 2
  study/solve      skipped because study/prepare failed under stop
  Inspect          /work/local/work/study/prepare/grid
```

### 2. Record and export structured evidence

Keep the submission host's SQLite database authoritative. Commit direct evidence with the transition. Reconstruct policy relationships from the saved tree. Collect evidence outside write transactions. Keep the current atomic exit receipt independent of optional diagnostics. Compute nodes must never append to a shared event stream or open the database.

| Question | Data to retain |
| --- | --- |
| Which execution? | Run and prior run IDs, occurrence ID and full address, attempt ID, backend, workflow digest, package and adapter versions, reused source attempt, payload digest and spec origin. Distinguish a planned ID from a launched attempt. |
| Why this state? | Ordered event sequence, old and new state, phase, stable reason code, short explanation, causal event or affected address, policy decision and source such as launcher, callback, reconciliation or operator. Record cancellation request and confirmation separately. |
| Where did time go? | Ready, staging, submission, acknowledgement, execution, receipt observation, verification and settlement timestamps. Use UTC with explicit offset, retain source precision and use monotonic durations within one process. Separate scheduler time from local observation time. Never infer execution time from polling latency. |
| What failed? | Launch error, payload exit, signal if known, wrapper outcome, receipt status, scheduler outcome and verification outcome separately. Distinguish absent, unreadable, malformed and conflicting evidence. Do not infer a signal solely from a shell exit above 128. |
| Which files? | Producer attempt, run-relative path and root, staging mode, kind, size in bytes, mtime and freshness baseline, hash algorithm and digest when collected. For each attempted check store rule, expected, observed and outcome. Mark unperformed checks explicitly. Reference logs and large artifacts by path. |
| What may have changed? | Optional host and runtime versions, executable or container identity, source revision and allowlisted module or application versions. Capture once per relevant scope. Do not dump the environment, command text, credentials, raw scheduler responses or log contents by default. |

Example report excerpt for the same failure. Identifiers are shortened for illustration. A skipped task has no payload outcome.

```json
{
  "schema_version": 1,
  "run_id": "8dc0f0cd",
  "through_event": 14,
  "status": "failed",
  "steps": [
    {
      "address": "study/prepare",
      "attempt_id": "8adbefab",
      "backend": "bash",
      "state": "failed",
      "exit_code": 0,
      "phase": "verification",
      "reason": "output_too_small",
      "outputs": [
        {"path": "grid", "status": "failed", "minimum_bytes": 10, "size_bytes": 2}
      ]
    },
    {
      "address": "study/solve",
      "state": "skipped",
      "reason": "parent_stop_policy",
      "caused_by": ["study/prepare"]
    }
  ]
}
```

**Format choices**

| Format | Recommended use |
| --- | --- |
| SQLite | Queryable run state, indexed observations and evidence linked to attempts. Preserve event order and avoid copying large artifacts into the database. |
| Versioned UTF-8 JSON | Primary portable report. One run document or one selected attempt, with the same typed fields as Python. Publish a [JSON Schema](https://json-schema.org/draft/2020-12) with every export and test round trips. Use objects for file checks, string identifiers, explicit units and nullable values with availability reasons. |
| [JSON Lines](https://jsonlines.org/) | Optional timeline for large runs. One event per line keyed by run ID and sequence, with attempt ID where applicable. Export from a consistent database read through a stated sequence number. Preserve original times and order. |
| CSV or [Parquet](https://parquet.apache.org/docs/overview/) | Later derived tables for comparing many runs. Keep attempt, Slurm step and file-check rows separate to prevent double counting. Add Parquet only if cross-run analysis warrants the dependency. |
| YAML, plain logs and pickle | Keep YAML for authoring and text for humans. Avoid [pickle](https://docs.python.org/3/library/pickle.html) for exchanged evidence because it is Python-specific and unsafe to load from untrusted sources. |

- [x] Keep essential diagnosis in SQLite by default. Make file export opt-in for a run or selected occurrence and attempt. Start with on-demand export under the local run's `diagnostics/` directory, separate from verified outputs. Include schema version, creation time, run ID and last included event sequence. Define compatibility before exposing new CLI options.
- [x] Use restrictive permissions and atomic publication. Redact sensitive paths and error details in shareable exports. Bound any explicitly requested log excerpts. Surface export errors and allow regeneration without changing a task result, writing a completion receipt or releasing work.
- [x] Add `local_1` and `slurm_2` fixtures for read, resume and reconciliation before schema changes. Preserve unknown historical fields as unavailable. Index new evidence by attempt so future retries can preserve the original record.

### 3. Collect Slurm evidence by purpose

The adapter already stores the batch token, job or array element ID, array index and latest scheduler state. The resolved profile holds the effective rounded wallclock. New snapshots retain the original request in seconds before rounding. A workflow step and a Slurm job step are different entities.

| Source | When and what to collect |
| --- | --- |
| [squeue](https://slurm.schedmd.com/squeue.html) | Extend the existing batched live query with separate reason and node fields (`%r`, `%N`) alongside `%i` and `%T`. Record reason changes with observation times. A prior wait reason may survive a later failure. |
| [scontrol show job](https://slurm.schedmd.com/scontrol.html) | Targeted investigation while the controller still has the record. Inspect identity, partition, account, QoS, nodes, effective limits and restart count where available. Derive expected log paths from the frozen submission layout. Treat a running job's end time as a projection. Avoid a controller call per element on routine reconciliation. |
| [sacct](https://slurm.schedmd.com/sacct.html) allocation | Retain the existing state fallback. Collect cluster, JobID, JobIDRaw, State, Reason, ExitCode, DerivedExitCode, Submit, Eligible, Start, End, ElapsedRaw, TimelimitRaw, ReqTRES and AllocTRES. Keep time limits in minutes distinct from elapsed seconds. Derive submit-to-start and eligible-to-start delays only with compatible timestamps. |
| [sacct](https://slurm.schedmd.com/sacct.html) with steps | For usage, query without `--allocations`. Retain separate allocation, `.batch`, `.extern` and numbered step records. Start with TotalCPU, MaxRSS and its task and node, then optional disk I/O, energy and GPU metrics. CPUTimeRAW measures allocated CPU-seconds. MaxRSS is a task maximum. Avoid summing maxima or combining parent totals with child rows. |
| [sstat](https://slurm.schedmd.com/sstat.html) | Optional live samples for a selected running step where accounting plugins support them. Include sample time and scope. Treat short jobs, unavailable metrics and unsupported sentinel values explicitly. Avoid background polling by default. |

- [x] Match cluster, submission identity, [array parent and index](https://slurm.schedmd.com/job_array.html) against the frozen map. Keep the raw job ID and Slurm step suffix. Filter every returned record, even on targeted queries. Preserve [exit status and signal](https://slurm.schedmd.com/job_exit_code.html) separately for each source. A derived exit code cannot replace a batch exit or receipt.
- [x] Keep narrow, explicit fields for routine queries. Use scheduler JSON for richer nested data where supported. Record client and parser versions where returned, validate response shape and allowlist fields. Test parsable text fallback, truncation, blanks, units and unknown states. Keep the public report schema independent of Slurm's wire format.
- [x] Record source, observed time, last successful query and availability per observation. Distinguish measured zero from unknown, delayed, unsupported, permission denied and query failure. Batch by job IDs, bound timeouts and retries, and coalesce unchanged samples. Permit later accounting enrichment for settled attempts without reopening them. Preview and offline inspection remain read-only.
- [x] Test contradictory evidence and partial outages. Optional metrics must never block progression. Missing required evidence still prevents success. Only terminal scheduler success, a zero receipt and verified outputs permit Slurm success.

### Coverage and limits

- [x] Test export failure, legacy read and recovery, stderr logging, file checks, delayed evidence, array identity and unavailable accounting with local and simulated clients.
- [x] Test accounting after controller purge and targeted live samples in the isolated Docker suite on `cwtest`. Keep these checks separate from production site acceptance.
- [ ] Validate site-specific accounting plugins, GPU usage, permissions and controller formats. Missing metrics remain unknown. Older runs support offline inspection without an automatic schema upgrade.
- [ ] Consider optional runtime, source and container provenance once a site-specific allowlist is defined. Historical events cannot supply missing timestamps or command outcomes.

### Diagnostic probes and acceptance cases

On 2026-12-16 the following probes ran inside the isolated Docker environment, Slurm 24.11.5, cluster `cwtest`, account `ci`, partition `local`. These are observations from one installation. No site acceptance is implied.

| Probe | Observation and regression target |
| --- | --- |
| Local Bash wrote two bytes to `grid` with a ten-byte minimum | Exit 0, verification failed, parent failed and successor skipped. The existing table truncated the path and gave no causal detail for the skipped row. Test full paths and consistent text, Python and JSON reasons. |
| Two direct `sbatch` elements with `--array=0-1%1`, each sleeping five seconds then exiting 7 | `squeue` reported `JobArrayTaskLimit` for the waiting element. Both eventually reported FAILED, ExitCode `7:0` and DerivedExitCode `0:0`. The second retained the throttle reason. Test separate wait history and failure evidence. |
| Inspect element `1_0` | Its raw job ID was `2`. The targeted controller JSON contained two job records. Match the exact element instead of taking the first row. The installed JSON parser reported `data_parser/v0.0.42`. |
| Compare `sacct -X` with step-inclusive accounting | Allocation-only TotalCPU was zero. Including steps gave 0.002 and 0.004 CPU seconds with blank MaxRSS. Test absence, precision and step scope. |
| Earlier isolated timeout and cancellation | Both wrappers wrote zero receipts. Show scheduler failure or cancellation even when receipt evidence looks successful. |

## Visualisation controls

- [x] Let users select and order displayed columns through CLI options,
  a configuration file or environment variables. Define precedence and
  validate unknown or duplicate columns. Preserve the current default view
  when no selection is supplied.
- [x] Support column filters for a string contained in a column, matching a
  column and excluding a string. Combine predicates with Boolean AND, OR and
  NOT and grouping. Define exact versus substring matching, case sensitivity,
  and handling of missing values before finalising syntax.
- [x] Keep filtering and column selection consistent across supported table
  and tree views. Preserve the ancestry needed to interpret filtered trees.
  Clarify compact submission previews and keep machine-readable output stable.
- [x] Test configuration precedence, column order, invalid expressions,
  Boolean grouping, missing values and nested runs. Add documentation showing
  the actual rendered output of representative selections and filters.

See the [rendered views and filter syntax](../docs/cli.md#select-columns-and-filter-steps)
and [compact submission preview](../docs/cli.md#preview-submissions). The 33 regression
cases in `tests/test_viz.py` passed with local Bash and simulated Slurm. The
installed wheel also ran the local workflow, displayed a filtered tree and
produced both JSON and compact Slurm previews offline.

## Output archiving

- [ ] Add an **archiver** helper to configure archiving of outputs from a
  specified step. Define its Python and YAML interfaces, source selection,
  destination and when it runs relative to output verification.
- [ ] Add an archiving sub-package that can copy, move, archive, compress and
  tidy selected code outputs for later ingestion into `common-qa`. Define
  supported formats and agree the ingestion metadata and directory layout
  with `common-qa` before fixing the interface.
- [ ] Preserve provenance linking archived files to the run, occurrence and
  attempt. Record file manifests and checksums and verify transferred data.
  Define conflict, retention and cleanup policies. Require explicit permission
  for destructive moves or deletion and preserve the only verified copy.
- [ ] Test interrupted transfers, repeated execution, missing files, path and
  symlink safety, and recovery. Keep historical run evidence usable after
  relocation and document a `common-qa` ingestion example.

## Simulation lifecycle and file contracts

### Simulation results

- [ ] Define an explicit simulation result with a stable identity, restart
  artifacts, checksums, metadata and provenance linking to the producer run and
  occurrence. Allow a later simulation to select that identity.
- [ ] Separate artifact location from identity. Record an archive manifest and
  verify copied artifacts before updating the location record. Handle
  interrupted transfers, missing archives, conflicts and retention.
- [ ] Preserve historical run records. Make moves explicit and recoverable,
  prevent deletion of the only verified copy, and decide how to handle
  external moves and archive immutability.
- [ ] Stage a verified copy or read-only reference into the later simulation.
  Test chained simulations, changed artifacts, interrupted archives and forks
  after relocation.

### Inputs

- [x] Accept absolute external sources and require workspace-relative destinations.
- [x] Document absolute external sources. Require destinations inside the step
  directory and reject traversal and symbolic links in staging paths.
- [x] Apply permissions, owner and group to each top-level staged copy.
  Preserve normal copy behavior for descendants and fail staging on a
  metadata error. Reject metadata settings for symbolic-link inputs.

### Outputs

- [x] Check ALL or ANY required strings, exact sizes and inclusive size
  ranges in bytes, and explicit modification time comparisons in Unix
  nanoseconds. Reject empty lists and record verification evidence separately
  from the command exit.
- [x] Search forward in bounded memory for UTF-8 substrings. The file tests
  cover multibyte matches across 64 KiB read boundaries.
- [x] Search backward in chunks, optionally within a final byte window.
  Full content hashing still reads the entire artifact.

See the [file contracts guide](../docs/guides/files.md) and the
[equivalent Python and YAML examples](../docs/examples/cookbook/file-contracts.md).

File-contract verification on 2026-12-20 — 308 tests passed on each of Python
3.12.15, 3.13.18 and 3.14.10, including local Bash and simulated Slurm runs of
YAML contracts and reusable steps with occurrence-bound sources. Ruff,
formatting, mypy, strict MkDocs and package builds passed. A fresh Python 3.12
wheel install ran the YAML recipe and created schema `diagnostics_3`. The
offline Slurm preview retained `--array=0-2%2`. No cluster runs were used for
this verification.

Native t-string verification — 310 tests passed on Python 3.14.10. Python
3.12.15 and 3.13.18 each passed 308 tests and skipped the two native t-string
cases. Fresh wheel installs verified the native path workflow on Python 3.14,
the YAML workflow on Python 3.12 and schema `diagnostics_3` on both.

The release snapshot passed 305 tests on Python 3.14 and 303 tests on
each of Python 3.12 and 3.13, with two version-specific skips on each.
The earlier working-tree counts included five payload-timeout cases.

### Shared task directories

- [ ] Allow a task to use another task's working directory by stable occurrence
  address. Validate ordering and reject concurrent writers and ambiguous
  references. Define staging, output ownership, cleanup, restart and fork
  behavior. Keep occurrence and attempt identities distinct. Test nested groups
  and conflicting paths.

## Slurm robustness

- [ ] Add adoption through reconciliation after an ambiguous submission. Require a unique match on the intended cluster, owner, batch token and expected array membership. Preserve the frozen index map and leave ambiguous cases unresolved.
- [ ] Retry individual failed elements with fresh attempt IDs and new receipt directories.
- [ ] Handle external scheduler signals and verify timeout receipt publication on an
  authorised partition. Measure startup delay and consider using the scheduler's
  actual allocation deadline so startup time counts against the payload budget.
  A killed or unreachable node can still prevent receipt creation.
- [ ] Add opt-in requeue after defining checkpoint and restart contracts. Slurm
  can restart the script with the same job ID. Track execution generations
  and receipts, reject stale results, bound restarts and require an explicit
  resume policy. Cover arrays and cancellation and prevent duplicate
  successor release.
- [ ] Evaluate preemption, node failure, delayed accounting, bounded command
  retries, shared storage outages and operator diagnostics. Keep ambiguous
  submissions unresolved until evidence identifies the job. Consult the
  [Slurm submission options](https://slurm.schedmd.com/sbatch.html) and
  [job states](https://slurm.schedmd.com/job_state_codes.html) for site behavior.

## Slurm verification plan

| Stage | Environment | Evidence |
| --- | --- | --- |
| 1 | Simulated scheduler client and real Bash in temporary directories | Test command rendering, frozen maps, out-of-order elements, duplicate callbacks, missing receipts, delayed or contradictory accounting, cancellation races and ambiguous acknowledgements. Exercise signal handling with short local deadlines. |
| 2 | Reproducible isolated Linux Slurm installation | Run controller and worker services with accounting enabled. Exercise real submission, arrays, throttling, split arrays, cancellation, time limits, requeue and accounting parsing. Pin versions and document setup and teardown. Record which site features the environment cannot reproduce. |
| 3 | Authorised site test partition | Record target, account, partition, limits and shared mounts. Verify permissions, environment, accounting latency, signals, timeouts, preemption or requeue where permitted, and array element mapping. Use small bounded jobs and clean up confirmed allocations. |
| 4 | Representative scale | Measure submission and reconciliation latency, scheduler command load and shared filesystem costs. Set production defaults from recorded results. |

Keep separate results for simulation, isolated Slurm and the real site.
Routine CI must not submit to a shared cluster. Capture commands, versions,
job IDs, timestamps, receipts and expected versus observed outcomes for
each integration run. Failed or missing evidence blocks acceptance of that
scenario.

Use uv for dependency locking, Ruff for formatting and linting, a strict type checker and CI checks for migrations, package builds and CLI smoke tests. Include a local worked example and a recovery guide with the first executable release. Measure callback latency, database contention and submission rates under representative fan-out before choosing production limits.

### Decisions to confirm before site testing

- Which target, account and partition are authorised? Which shared paths, accounting records and job ownership fields are available?
- Who runs `reconcile --apply` on the submission host, and at what interval? Is manual advancement sufficient or is a site-approved scheduled trigger required?

## Gate 5 verification status

### Implemented and verified offline

- [x] Validate Slurm CPU layouts, memory, wallclock and array limits in Python and YAML.
- [x] Group eligible parallel siblings, freeze the array map and render Bash jobs.
- [x] Integrate submission, scheduler IDs, accounting, cancellation and recovery with the run tree.
- [x] Keep SQLite on the submission host and put jobs and results in a separate shared directory.
- [x] Add offline previews, worked examples, simulated integration tests and contributor instructions.
- [x] Run the full suite on Python 3.12, 3.13 and 3.14, strict docs, Ruff, mypy, wheel installation and the offline CLI preview.

Diagnostics verification on 2026-12-16 — 281 tests passed on each of Python 3.12.12, 3.13.11 and 3.14.2. Ruff, formatting, mypy, strict documentation and package builds passed. A fresh Python 3.13 wheel installation ran the local example, created schema `diagnostics_3` and round-tripped a version 1 report. The offline CLI preview of `examples/slurm.yaml` showed `--array=0-2%2`. Routine pytest runs use no live scheduler. Use [the pilot guide](../docs/guides/slurm.md) for the expected layout and commands.

- [x] Run the 22 scenarios in [the shared suite](../tests/test_workflows.py) against both Bash and simulated Slurm. Check serial and nested handoff, parallel policies, command failure, pause, resume, forks, file contracts and interrupted verification.

### Isolated Slurm verification

- [x] Build and run a disposable controller, worker and accounting service with `bash integration/slurm/run.sh`. See [setup, teardown and limitations](../integration/slurm/README.md).
- [x] Verify the example, split arrays, per-array throttling, frozen indices, accounting fallback after controller purge, running cancellation and timeout.
- [x] Run the same 22 cases on isolated Slurm plus [four scheduler checks](../tests/slurm_checks.py). On 2026-12-16 all 26 passed in 177.20 seconds on Linux ARM64 with Slurm 24.11.5. This included live controller and step observations, accounting refresh after controller purge and the Docker init process for reaping cancelled jobs.
- [x] Verify [persistent development](../docs/guides/development.md#keep-slurm-running-while-editing), live source edits, filtered pytest output, retained run files, manual submission and reconciliation to 540, teardown and recreation.
- [x] Share one named image across both launchers. Verified replacement after a Dockerfile change and reuse by both modes. Teardown left one named image and no containers. Five focused Slurm cases passed across these checks.
- [ ] Confirm the manual GitHub Actions workflow on Ubuntu x86-64. Requeue remains deferred until the adapter supports it.

Initial single-node evidence on 2026-12-16, 21:45:28–21:46:55 UTC, Docker Desktop Linux ARM64, Slurm 24.11.5, MariaDB 11.8.9 and Python 3.13.5. Cluster `cwtest`, account `ci`, partition `local`. The launcher exited zero and removed the container and network.

| Jobs | Expected and observed |
| --- | --- |
| 1 and 2 | Slurm reported TIMEOUT and CANCELLED respectively. Both wrappers wrote zero receipts. The runner correctly recorded failure and cancellation. The reconciliation report now reflects cancellation. |
| 3_0–3_2 and 6 | Three array elements and a separate reduction completed with zero receipts and verified sum 540. |
| 7_0–7_1 and 8_0–8_1 | Both arrays ran concurrently, with one element at a time per array. All four indices matched the maps and reconciliation succeeded from accounting and zero receipts after controller purge. |

These services share a container filesystem and use process groups with cgroups disabled. Site permissions, shared mounts, multi-node execution and resource isolation remain unverified.

### Cluster acceptance still required

- [ ] Verify compute-node mounts, CLI permissions, site resource limits, accounting and environment on a real test partition.
- [ ] Run serial and parallel jobs, throttled and split arrays, cancellation, timeout, lost receipts and delayed accounting on that partition. Compare element IDs and outputs to the frozen maps.
- [ ] Measure submission and reconciliation costs at representative scale before choosing production defaults.

## Deferred delivery

- [ ] PostgreSQL and multi-host database writers remain outside this iteration. Run the same persistence tests against both databases when this work resumes.
- [ ] Gate 4: implement dynamic suites, manifest-driven parameter spaces and iteration. Verify zero, one, many, invalid and excessive counts, interrupted expansion, deterministic sampling and convergence limits. Static Slurm arrays remain separate from dynamic expansion.
