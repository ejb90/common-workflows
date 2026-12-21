# Development

From the checkout root, install the locked dependencies and build the documentation.

```sh
uv sync --locked --group docs
uv run --locked --group docs mkdocs build --strict
uv run --locked --group docs mkdocs serve
```

Open the local address printed by MkDocs. Changes to pages in `docs/` trigger a rebuild. The site uses the Common Tools Material theme, with the navigation in `mkdocs.yml` and shared styling in `docs/stylesheets/extra.css`.

## Run the same workflows on three backends

Run these commands from the checkout root. The first runs the shared suite twice with local Bash and simulated Slurm. The second runs the same scenarios on a fresh Docker Slurm installation plus scheduler-specific checks. Only the second requires Docker.

```sh
uv run --locked pytest -v tests/test_workflows.py
bash integration/slurm/run.sh
```

The shared cases cover serial file handoff, parallel ALL, ONE and NONE policies, nested joins, failed commands, start-at forks, stop-after and resume, and recovery after interrupted verification. They also check copied directories, links, checksums, changed restart evidence, missing inputs, UTF-8 text across a read boundary, file size, freshness, wrong types and unsafe outputs.

Use pytest filters to shorten the development cycle.

```sh
uv run --locked pytest -v tests/test_workflows.py -k 'parallel and simulated'
bash integration/slurm/run.sh -k 'parallel or recovery' -x
```

Read the backend in each test name, for example `test_serial_file_handoff[slurm]`. Pytest prints each outcome and a final summary. Use `-x` to stop on the first failure and `-s` to see reconciliation reports. The full Docker run includes a real timeout and can take several minutes.

### Keep Slurm running while editing

Use Docker Desktop in Linux container mode or Docker Engine with at least two CPUs. Start one development cluster, then rerun selected tests as you edit.

```sh
bash integration/slurm/dev.sh up
bash integration/slurm/dev.sh status
bash integration/slurm/dev.sh test -k 'serial or output_failure'
bash integration/slurm/dev.sh test
bash integration/slurm/dev.sh shell
```

Both Docker modes share `common-workflows-slurm:local` and mount `src/`, `tests/` and `examples/` read-only from this checkout. New processes pick up edits immediately. The launchers rebuild only when the image is missing or the dependency files, Dockerfile, Docker ignore file or in-container scripts change. After those changes, recreate the development cluster with `down` and `up` once you have saved your results. Teardown removes unused, untagged project images and retains the named image and build cache. Use only trusted code. The development container has its own controller, worker and accounting database. It uses an internal Docker network with no published ports.

The shell opens as `runner` in `/work`. Try this example **inside the container** with fresh directory names.

```sh
common-workflows conduct /opt/workflows/examples/slurm.yaml --directory demo --shared-directory demo-shared
squeue
common-workflows reconcile demo --apply
common-workflows viz demo --table
```

Repeat `common-workflows reconcile demo --apply` as the jobs finish. The first stage releases a separate reduction. Once the run succeeds, inspect the result and leave the shell.

```sh
cat demo-shared/work/study/total/total.txt
sacct -X --array -o JobID,State,Start,End,ExitCode
exit
```

The total should be **540**. Exiting the shell keeps the container running. Each test invocation prints its own `/work/tests-…` directory. Look under `cases/` for the run databases, shared workspaces, attempt logs and frozen maps. The session also saves `receipts.txt` and an `accounting.txt` snapshot of the cluster, which can include earlier jobs.

From the host you can inspect files without opening a shell. Copy anything you need to keep before teardown.

```sh
bash integration/slurm/dev.sh exec ls -l /work
docker cp common-workflows-slurm-dev:/work/demo-shared ./saved-demo-shared
```

**Removing the cluster cancels any remaining work and deletes its files and accounting history.** Run this from the host when finished.

```sh
bash integration/slurm/dev.sh down
```

### Add a scenario

Add a test in `tests/test_workflows.py` using the `backend` fixture. Leave the workflow scheduler unset so the fixture can select it. Use `backend.run(workflow)` to wait for success, `expected="failed"` or `expected="paused"` for other outcomes, and `backend.work()` for the working tree. Use `backend.submit(workflow)` when you need to inspect an active run. Keep checks specific to the isolated scheduler in `tests/slurm_checks.py` and deterministic scheduler fault injection in `tests/test_slurm_runs.py`.

## Update a diagram

Concept diagrams use Graphviz DOT sources in `docs/diagrams/`. Install
Graphviz so that `dot` is on your path, edit the relevant source and run
`bash scripts/render-diagrams.sh` from the repository root. Commit both the
source and generated SVG. Pages embed the SVG with descriptive alternative
text, so the published site needs no Graphviz service.

## Follow a task through the code

| Question | Module in `src/common_workflows/` | What to look for |
| --- | --- | --- |
| How do Python and YAML reach the same tree? | `specification.py`, `models.py` | Overlay files, resolve references and validate step placements |
| What happens when a run starts? | `api.py`, `store.py` | Validate restart boundaries, snapshot the specification and create the run database |
| Which step can run next? | `engine.py` | Apply policies and propagate child outcomes to ancestors |
| How does an action start? | `store.py`, `local.py` | Claim a pending step in SQLite, commit, then dispatch outside the transaction |
| How does a task finish? | `local.py`, `files.py` | Save the exit receipt, mediate the result and verify declared outputs |
| How does a retry preserve evidence? | `retries.py`, `history.py`, `checkpoints.py` | Select verified checkpoints from one attempt, retain its workspace and record the replacement attempt |
| How are Slurm jobs submitted? | `arrays.py`, `batch.py`, `slurm.py` | Freeze eligible siblings, submit once and reconcile each result against scheduler evidence |
| What does the operator see? | `cli.py` | Format states, events and diagnostics for the terminal |

Each submission host uses advisory file locks under `.recovery/` in its local
run directory. Attempt IDs protect local work and batch tokens protect Slurm
submissions. A launcher holds the lock through the work and checks the
committed claim again before acting. Recovery skips a busy lock. The operating
system releases locks on process exit. Leave the files in place so concurrent
workers always lock the same inode.

For example, when a command exits with zero, the callback requests verification. A missing required file can still fail the task. A repeated callback sees the updated state and leaves the existing decision in place. The [recovery guide](recovery.md) explains how to inspect this evidence.

## Check a change

The full test suite needs GNU `timeout` on `PATH` for the payload timeout
tests. On macOS with Homebrew, run these commands in the test shell.

```sh
brew install coreutils
export PATH="$(brew --prefix coreutils)/libexec/gnubin:$PATH"
timeout --version
```

Run the full Python 3.12–3.14 pytest matrix with Nox. Each session uses a
separate environment under `.nox/` and installs from `uv.lock`. Nox runs the
three sessions in parallel and reports each result.

```sh
uv run --locked --group nox nox
uv run --locked --group nox nox -s tests-3.12 -- tests/test_models.py
```

Run pytest directly to check only the current project interpreter.

```sh
uv run --locked pytest -q
uv run --locked ruff check
uv run --locked ruff format --check
uv run --locked ty check src
uv build
```

Keep each fenced Python example self-contained. The documentation tests run standalone Python blocks in temporary directories with a copy of `examples/`. Include assertions for the expected output.

For each [workflow example](../examples/cookbook.md), add one page under `docs/examples/cookbook/` and register it in `mkdocs.yml`. Put one complete Python example in the Python tab and the corresponding specification and shell commands in the YAML tab. Bind the root workflow to `workflow` in Python. The tests execute that script in a fresh directory, load the YAML and compare the resolved steps. Group related recipes under a topic in the **Examples** navigation and link each page from the [examples index](../examples/cookbook.md). The tests find recipes recursively and check that each appears in the navigation.

For suite recipes, define a `suite:` root or nest a suite in a workflow’s `tasks`.
Use the bundled `examples/` data and resolve search directories relative to the YAML file.

For the [composition guide](../examples/yaml.md), include the bundled YAML files as snippets to keep them aligned with the CLI tests.

Run `uv run --locked pytest -q tests/test_docs.py tests/test_examples.py` for a focused check. A strict MkDocs build checks the navigation, internal links, snippet paths and generated [API reference](../reference/index.md).
