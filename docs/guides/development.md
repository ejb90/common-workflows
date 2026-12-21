# Development

From the checkout root, install the locked dependencies and build the documentation.

```sh
uv sync --locked --group docs
uv run --locked --group docs mkdocs build --strict
uv run --locked --group docs mkdocs serve
```

Open the local address printed by MkDocs. Changes to pages in `docs/` trigger a rebuild. The site uses the Common Tools Material theme, with the navigation in `mkdocs.yml` and shared styling in `docs/stylesheets/extra.css`.

## Run the same workflows on three backends

See [Testing Slurm](slurm-testing.md) for local Bash, simulated Slurm and isolated Docker scenarios.

### Keep Slurm running while editing

Use the [persistent Docker test cluster](slurm-testing.md#keep-slurm-running-while-editing) to rerun scenarios as you edit.

- [Add a Slurm scenario](slurm-testing.md#add-a-scenario){ #add-a-scenario }
- [Update a diagram](writing-docs.md#update-a-diagram){ #update-a-diagram }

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
