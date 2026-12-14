# Common Workflows design and delivery plan

**Status** — Proposed design for Python 3.12–3.14. This document is the only deliverable for the planning phase.

## Architecture decisions

| Question | Recommendation | Consequence |
| --- | --- | --- |
| Should jobs share a database? | Yes. Store the run tree, attempts and pending submissions transactionally. Keep large files in the run directory. | SQLite suits one host. Use PostgreSQL from the first multi-node trial. |
| Can a job mediate its own completion? | Yes, where the site permits database access and submission from compute nodes. Provide a one-shot recovery command. | A hard kill can leave the run waiting until someone invokes recovery. Unattended recovery needs an independent trigger. |
| Can we avoid a fixed DAG? | Yes. Each step has one parent. Serial order and parallel joins express all scheduling dependencies. | No arbitrary cross-branch waits. Group dependent work into stages or reconsider the model if that becomes limiting. |
| How can we validate a growing tree? | Validate templates before launch and each concrete expansion before admitting any of its children. | Discovering invalid data at runtime fails the enclosing step with a precise diagnostic. |
| What if a task discovers N more tasks? | Follow it with a suite driven by a validated, immutable result manifest. | A repeated callback reconstructs the same children even if the original file changes. |

The key invariant is that **only a committed decision can release work**. A job reports its own result. The mediator evaluates the affected ancestors and records what may run next. A scheduler adapter carries out those decisions. No process needs to poll siblings while holding an allocation.

## From specification to run

Python is the primary interface. Expose conduct, Task, Workflow, input and output types, helpers and scheduler types from common_workflows. Calling conduct validates and snapshots the specification, creates a run and returns a handle with its ID and location. Local execution can wait for completion. Batch submission returns after the initial handoff. Callbacks load the snapshot and never re-execute the user's Python entry point.

Separate reusable definitions from step occurrences and attempts. A definition can be reused in two branches. Each placement gets a distinct occurrence ID and stable address built from parent and child keys. Names are display labels and may repeat. Require explicit keys where names collide and use the address for restart selection. A retry creates a new attempt ID under the same occurrence.

| Concept | Responsibilities |
| --- | --- |
| Step | Abstract base with name, ID, path, commands, inputs, outputs and optional scheduler. Resolve relative paths against the parent directory. Default to a distinct directory per occurrence and isolate retries. |
| Task | Executable leaf. Stage inputs, execute the ordered commands in one shell session, verify outputs and report the result. |
| Workflow | Ordered list of child tasks or workflows, mode, success rule and failure policy. Stage shared inputs once on entry and check declared outputs on exit. Inherit scheduler defaults down the tree. Represent workflow commands as explicit setup or teardown tasks so failures are visible. |
| Scheduler | Named execution profile, resource request and adapter for validation, rendering, submission, inspection and cancellation. Keep shell choice separate so Slurm can run Bash. |
| Mediator | Apply an event to persisted state, decide which siblings are eligible and propagate completion up the parent chain. Keep filesystem and scheduler calls outside this decision. |

Run staging and verification that require filesystem access as recorded actions with their own results. A parent waits for successful staging before releasing children and for final checks before reporting success. A failed setup or required output check fails its own step regardless of child thresholds.

**File contracts.** Inputs specify a source, destination and copy or link mode. Require a completed producer or an external source. Check that a declared producer is guaranteed to finish before the consumer starts. Reject sibling dependencies inside a parallel group. Restrict writes to the run workspace, detect conflicting destinations and prevent writes through symlinks outside it. Treat linked inputs as read-only. Outputs can require existence, type, minimum size, text content, or a modification time relative to a recorded baseline. Prefer fresh attempt directories over timestamps alone. Retain the failed check, observed value and log paths.

### YAML composition

Use a safe YAML loader with duplicate-key rejection and Pydantic v2 models shared with Python. Accept named schedulers, tasks, reusable workflows and helpers plus a root workflow. Resolve references after merging files in CLI order. Require a backend in the profile or a site default so a resource request cannot silently run on the login host.

- Merge mappings recursively. Later scalar values win. Replace entire lists, including commands and child order. Reject incompatible types and ambiguous nulls. Use an explicit removal operation for inherited optional keys.
- Resolve source paths relative to the declaring file, preserving file and key provenance through overrides. Show the effective specification and origins in dry-run output.
- Reject unknown fields, missing or ambiguous references, recursive definitions, invalid resources, empty static groups and unsafe paths. Bound nesting, aliases, expansion size and total run size. Validate even unselected templates for structural errors.
- YAML may select registered helpers and checks. Disallow arbitrary imports and evaluated expressions. Shell commands still make a workflow trusted executable input. Warn before users run third-party specifications. Store secret references only.

Persist the resolved, versioned specification, digest, relevant package and adapter versions, defaults and generated parameters. Require named, versioned providers for deferred Python logic that must run on another node. Reject unresolved closures during validation.

## Execution semantics

Default to serial, ALL and stop on failure. A serial group releases one child at a time. A parallel group makes all eligible children ready together, subject to concurrency limits and available resources. Parallel execution promises eligibility, not simultaneous start.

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

Render a versioned Bash script or Slurm job file per attempt. Quote generated arguments, keep user commands intact and preserve shell state between commands. Install an exit handler before staging, capture the original exit code, record a result file atomically and invoke common-workflows mediate on ordinary success or failure. Keep wrapper bookkeeping separate from the payload shell. A callback failure must remain visible without overwriting the payload result. Reserve wallclock time for reporting where practical.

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

**Suite** repeats a template with a finite list of input records. **Parametrisation** generates records from a grid or a seeded sampling strategy and binds typed values to input, command argument and resource fields. Persist the realised samples and quote substituted arguments. **Iterator** admits one iteration at a time, records the result and stopping decision, then stops or creates the next child. Require a positive maximum and a declared outcome on exhaustion, defaulting to failure if convergence was required.

For a discovery task followed by a dynamic suite, use this protocol.

1. Discovery publishes a versioned manifest with stable item keys and parameters, or a count for indexed work. Declare the manifest as a required output.
2. Read it once into a durable snapshot. Check schema, uniqueness, size, allowed fields, paths, resources and remaining run budget. Reject negative counts. Require explicit permission for zero items, then apply the threshold to the empty set.
3. Persist the digest, expected count and expansion identity against the parent and producer attempt. Insert validated children in deterministic order. For large suites use resumable batches and keep admission closed until the expansion is sealed.
4. Release children within the concurrency limit. An open expansion cannot settle even if all currently visible children have finished. Replays use the stored snapshot. A different digest for the same expansion is a conflict.
5. Join using the normal workflow rules. A following reduction receives the recorded output locations and outcomes, including failures when continue was selected.

**Starting and stopping at a step.** Select a prior run and an unambiguous occurrence address. Fork a new run with a provenance link. Reuse only successful prerequisites whose resolved definitions, inputs and artifacts still match. Revalidate outputs and reject missing evidence with a list of prerequisites to rerun. Regenerate downstream expansions when their producer changes. Never edit the historical run.

For a stop-after boundary, finish the selected subtree and pause before releasing successors. In parallel groups select the whole group as the boundary or reject an ambiguous partial selection. Resume from the saved state after checking compatibility. Distinguish a deliberate pause from cancellation and from retrying a failed attempt.

## Scheduler and operator interfaces

Use a local Bash adapter first, then Slurm. Keep Fish rendering and MOAB as later extensions. For local work use a foreground launcher that waits for child processes and passes results through the same mediator. Avoid recursive launcher chains. Validate shared paths, executable availability, environment setup and site permissions during preflight.

Resource factories combine site defaults with explicit values and solve only declared relationships. For a uniform layout, total ranks equal nodes times ranks per node, and cores per node required equal ranks per node times CPUs per rank. Infer a missing term only when uniquely determined and integral. Reject contradictions, nonpositive values, oversubscription and unresolved mandatory fields. Keep memory per node and memory per CPU distinct. Accept positive finite integer or float seconds, timedelta and documented duration strings such as HH:MM:SS or D-HH:MM:SS. Round up to backend resolution, show the effective request and check site limits after rounding.

Use [Slurm arrays](https://slurm.schedmd.com/job_array.html) only for independent children with matching submission profiles. Freeze the index-to-attempt mapping before dispatch. Track individual element results regardless of completion order. Respect site array limits, split oversized batches and fall back to separate jobs for heterogeneous work. Retry only selected failed elements.

| Click command | Operator experience |
| --- | --- |
| common-workflows conduct | Load ordered YAML files, validate, preview the tree and rendered scripts, launch or fork with start and stop boundaries. Dry runs perform no submission or payload execution and mark unresolved expansions. |
| common-workflows mediate | Report an attempt result using the persisted run identity. Print the accepted transition and actions released. |
| common-workflows viz | Show a Rich tree, status table or event timeline, with a JSON view for automation. Include attempts, scheduler IDs, failures and reasons for waiting. |
| common-workflows reconcile | Inspect missing callbacks, ambiguous submissions and pending actions. Apply confirmed repairs and record the evidence. |
| common-workflows resume and cancel | Continue a paused run or close admission and request cancellation. |

Organise the package under src/common_workflows. Keep step, task and workflow models separate from scheduler adapters, helper expansion, specification reading, persistence, mediation and rendering. Share one transition engine between conduct, callbacks and recovery. CLI and visualisation consume the public services. No daemon module is needed initially.

## Delivery and acceptance gates

| Phase | Deliverable | Evidence required before moving on |
| --- | --- | --- |
| 1 | Replace the starter entry point during implementation, widen the current Python 3.14 minimum to 3.12, establish packaging, typed models, validation and a pure transition engine. | Run pytest on 3.12, 3.13 and 3.14. Cover nested serial and parallel groups, every policy combination and invalid definitions. Use Hypothesis to permute events and check invariants. |
| 2 | Local Bash, SQLite, file checks, conduct, mediate, viz and recovery. | Run real shell tasks in temporary directories. Race concurrent processes, duplicate callbacks and interrupt dispatch before and after commit. Verify one successor action and preserved exit evidence. |
| 3 | YAML composition, snapshots, pause, fork and restart. | Equivalent Python and YAML inputs produce equivalent resolved trees. Test override provenance, conflicting paths, changed inputs, stale outputs and ambiguous addresses. |
| 4 | Suites, parametrisation, iteration and manifest-driven expansion. | Exercise zero, one, many, invalid and excessive counts, interrupted expansion, deterministic sampling and convergence limits. |
| 5 | PostgreSQL, Slurm, site preflight and arrays. | Run the same persistence tests against both databases. Simulate scheduler faults, then verify submission, cancellation, timeouts, accounting delays and array mapping on a real test partition before claiming cluster support. |

Use uv for dependency locking, Ruff for formatting and linting, a strict type checker and CI checks for migrations, package builds and CLI smoke tests. Include a local worked example and a recovery guide with the first executable release. Measure callback latency, database contention and submission rates under representative fan-out before choosing production limits.

### Decisions to confirm before the cluster pilot

- Can compute nodes reach PostgreSQL and submit follow-on jobs? Which shared paths, accounting records and submission identifiers are available?
- Does NONE mean zero successes required, and should ONE wait for all children? This plan waits so downstream jobs see stable outputs.
- Is manual recovery acceptable after a lost callback, or must the site provide a scheduled recovery trigger?
