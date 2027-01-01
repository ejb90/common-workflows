# Working on common-workflows

This repository implements a Python 3.12–3.14 workflow runner. Read `PLAN.md` for remaining work and acceptance criteria, and `README.md` for current usage. Gate 5 supports production Slurm jobs and arrays; site acceptance remains open. PostgreSQL and Gate 4 dynamic expansion are deferred. Keep simulated and real-cluster results separate.

## Plan maintenance

Keep `PLAN.md` and any `TODO.md` current as implementation and verification
progress. Remove completed checklist items from active plans once their
acceptance criteria are met. Preserve useful evidence and design rationale in
`history/` or the relevant documentation. Keep partially completed work focused
on the remaining acceptance criteria, and review both files before reporting
completion.

## Agent collaboration

The main agent orchestrates the work. Delegate coding, testing and documentation
to separate agents when those activities are part of the task. Give each agent
the relevant design decisions, acceptance criteria and a distinct set of files
to edit. Run independent work in parallel and preserve existing checkout changes.

- The coding agent implements the agreed behaviour and reports interface changes.
- The testing agent adds regression coverage, runs relevant checks and reports
  failures or gaps to the main agent.
- The documentation agent updates usage, examples and guides and verifies the
  documentation build.

The main agent coordinates dependencies, reviews the combined diff, resolves
conflicts, verifies the integrated result, updates the delivery checklist in
`PLAN.md` and reports results to the user. Keep real-cluster actions subject to
the authorisation requirements below across all agents.

## Set up and verify

Use a local filesystem, Bash and uv. From the repository root run the relevant checks below.

```sh
uv sync --locked --group docs
uv run --locked pytest -q
uv run --locked ruff check
uv run --locked ruff format --check
uv run --locked ty check src
uv run --locked --group docs mkdocs build --strict
uv build
```

CI tests Python 3.12, 3.13 and 3.14. Run the same pytest matrix locally with
`uv run --locked --group nox nox`. Nox gives each version a separate environment
and installs from `uv.lock`. Use `-s tests-3.12 -- <pytest arguments>` to select
a version and pass pytest options. Check packaged migrations by running the
built wheel in a fresh environment.

## Code map

- `src/common_workflows/models.py` defines the Pydantic models and resolves reusable definitions into occurrences with stable addresses. `specification.py` merges YAML layers before resolving references. Keep Python and YAML equivalent.
- `engine.py` makes pure decisions over a serial or parallel tree. Test policy changes against nested groups, out-of-order finishes, cancellation and admission limits in `tests/test_engine.py`.
- `store.py` owns SQLite transactions, snapshots, claims and event history. Add schema revisions under `migrations/versions/`. Preserve existing local snapshots and check legacy read, resume and recovery paths when changing fields.
- `api.py` handles lifecycle operations and fork provenance. `files.py` handles staging, verification and hashes. Reuse only validated prerequisites. Never mutate previous runs to perform a fork.
- `local.py` drives the foreground worker pool, local callbacks and reconciliation. `batch.py` coordinates Slurm decisions. `arrays.py` groups siblings and freezes scripts and mappings. `slurm.py` owns scheduler commands and response parsing.
- `cli.py` exposes Click commands. Keep `viz --json`, dry runs, CLI help and the Python API aligned.

## Execution invariants

Commit claims before external effects. Keep scheduler calls, process execution and file scans outside write transactions. Duplicate callbacks must not launch duplicate successors. Preserve command exit evidence independently of output verification.

Keep SQLite local to the submission host. Compute nodes use a separate shared directory and write per-attempt receipts. Only eligible siblings of one parallel parent with identical profiles may share an array. Preserve the frozen index map regardless of task completion order. A scheduler acknowledgement means submission only. Require terminal scheduler evidence, a zero receipt and output verification for success. Missing evidence must not cause automatic resubmission.

Use `uv run --locked common-workflows conduct examples/slurm.yaml --dry-run` for an offline preview. The Slurm tests use simulated clients and actual Bash scripts in temporary directories. Keep routine tests independent of a live scheduler. Real submissions and cancellations affect cluster resources. Only perform them as part of an authorised cluster test with a known target, account and partition.

## Documentation

Use MkDocs Material with the sibling Common Tools styling. Keep the top-level navigation label **Examples**. Give each workflow pattern a page with equivalent Python and YAML tabs. The tests execute the Python example and compare its `workflow` against the YAML definition. See `docs/guides/development.md` for the conventions. Keep site output and run artifacts out of Git.
