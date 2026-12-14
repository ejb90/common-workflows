# common-workflows

Compose nested serial and parallel workflows in Python or YAML. Run Bash tasks locally or submit jobs and arrays through the experimental [Slurm adapter](docs/guides/slurm.md). SQLite stays on one host. See the [Gate 5 checklist](TODO.md) for outstanding cluster validation. Use Python 3.12–3.14, Bash and a local filesystem on macOS or Linux.

## Documentation

Start with the [quickstart](docs/quickstart.md), [workflow concepts](docs/concepts.md) or [workflow examples](docs/examples/cookbook.md). The [full site](docs/index.md) includes YAML composition, recovery, CLI examples and a generated API reference.

Preview the Material site from the repository root with `uv run --locked --group docs mkdocs serve`. To build the static site in `site/`, run `uv run --locked --group docs mkdocs build --strict`.

## Try it

From the checkout, install the locked environment with `uv sync --locked`. The example squares two numbers in parallel, waits for both results, then adds them. Only run trusted specifications. Commands run with your permissions, and the snapshot, scripts and logs may contain anything you put into commands. Use environment references for secrets.

```sh
uv run common-workflows conduct examples/local.yaml --dry-run
uv run common-workflows conduct examples/local.yaml --directory demo --stop-after demo/squares
uv run common-workflows viz demo
uv run common-workflows resume demo
cat demo/work/demo/total/answer.txt
```

The answer is 13. Overlay [override.yaml](examples/override.yaml) on [local.yaml](examples/local.yaml) to change the second operand and get 20.

```sh
uv run common-workflows conduct examples/local.yaml examples/override.yaml --directory changed
uv run common-workflows viz changed --table
uv run common-workflows viz changed --timeline
uv run common-workflows viz changed --json
```

Choose a **new directory** for each run. Without `--directory`, the launcher picks a unique path under `.common-workflows/`. The launcher waits until the run completes, pauses or needs recovery. Use `--jobs` to change the foreground worker limit (default 4). Each worker can handle staging, execution or verification. A parallel workflow's `max_parallel` separately bounds its active direct children.

## Slurm pilot

Preview [a three-element array followed by a reduction](examples/slurm.yaml) without installing Slurm or submitting jobs.

```sh
uv run common-workflows conduct examples/slurm.yaml --dry-run
```

For real jobs, read the [Slurm pilot guide](docs/guides/slurm.md) first. The submission host needs a local database directory and a separate shared workspace. After handoff, use `reconcile --apply` on that host to check accounting, verify outputs and release successors. Simulated clients and Bash scripts exercise this path in CI. A live cluster pilot is still outstanding.

## Python

```python
from pathlib import Path
from common_workflows import Input, Output, Task, Workflow, conduct

prepare = Task(
    name="prepare",
    commands=["message=ready", 'echo "$message" > result'],
    outputs=[Output(path=Path("result"), contains="ready")],
)
finish = Task(
    name="finish",
    inputs=[Input(producer="example/prepare", source=Path("result"))],
    commands=["cat result"],
)
run = conduct(Workflow(name="example", tasks=[prepare, finish]))
print(run.id, run.directory, run.status)
```

- Commands share a Bash session with `set -eo pipefail`. Declare setup or teardown as tasks. Check `run.status` in Python. The CLI returns a nonzero exit code on a failed conduct or resume.
- Each placement has a full address formed from ancestor keys. The key defaults to the name. Set unique keys for repeated names. Paths default to keys and nest inside the parent's working directory. Call `resolve(workflow)` to inspect all placements.
- A task inherits its nearest scheduler or local Bash. `BashScheduler(wallclock=60)` sets a per-task timeout in seconds. Positive fractional seconds round up. Timedeltas and strings like `"00:01:00"` and `"1-02:00:00"` also work.
- An external input is relative to the Python caller's working directory or the YAML file that declared it. Set `destination` to rename it. Copy is the default. Linked inputs must be treated as read-only by commands. Producer inputs name an earlier step's declared output and require its success.
- Outputs default to files. Set `kind` to `directory` or `any`, require `min_size` bytes, search for UTF-8 `contains` text or require a modification time since staging with `fresh`. Directory hashes include descendant names and contents. Keep output trees free of symbolic links.

### Workflow rules

A serial group advances in order. A parallel group admits independent children together. Both wait for completion before checking their own outputs. The default `failure: stop` skips unstarted siblings on failure and fails the group after admitted work settles. With `failure: continue`, all eligible siblings run and `success` decides the outcome. Use `all` (default), `one` (at least one) or `none` (no minimum). Failed steps remain visible even when the root succeeds. Cancellation closes admission and asks the active foreground launcher to kill local process groups.

### YAML composition

Use named `schedulers`, `tasks`, reusable `workflows` and a root `workflow`. A scheduler profile needs `backend: bash` or `backend: slurm`. Use a reference such as `{ref: prepare, key: first}` to place a template with a different key. Quote commands like `"true"` that YAML might interpret as booleans.

Files merge left to right. Nested mappings merge, lists replace completely, later scalars win and `{$remove: true}` removes an inherited key. Nulls, duplicate keys, unknown fields and recursive references are errors. Dry runs print resolved definitions, scripts, field origins and warnings without creating a run. `load_spec(*paths)` returns the Python workflow and origin map.

## Restart and recovery

Use a full address for a boundary. Select a parallel group as a whole. A successful stop boundary pauses before successors are released. Resume loads the saved specification and rechecks declared inputs and successful outputs. To rerun a suffix with a new definition, fork into a new directory.

```sh
uv run common-workflows conduct examples/local.yaml --prior demo --start-at demo/total --directory fork
uv run common-workflows reconcile fork
uv run common-workflows reconcile fork --apply
```

A fork checks prerequisite definitions, source hashes and output evidence, stages inputs and copies declared results. Undeclared side effects cannot be checked or restored. If evidence is missing or stale, move the start back to the earliest affected prerequisite. The previous run remains unchanged.

Each run contains `run.sqlite` (snapshot, checksums, states, attempts and events), `work/` (step directories) and `attempts/<id>/` (scripts, stdout, stderr and atomic exit receipts). Keep these together on local disk. A step's pending state is its durable action. The launcher claims actions under a short SQLite write transaction. The Bash wrapper calls `mediate` after saving its exit status. Duplicate receipts cannot release a second successor.

1. Inspect the tree and timeline. To stop a live run, use `common-workflows cancel DIRECTORY` from another terminal.
2. Once the foreground launcher has exited, preview `reconcile DIRECTORY`. With `--apply`, recovery replays saved receipts, repeats interrupted checks and drains pending work.
3. A missing receipt can mean the process is still running. Inspect the logs, recorded PID and actual process state. Only after confirming an attempt stopped, use `reconcile DIRECTORY --apply --fail-attempt ID` to record failure. To retry, fork from the affected step.

There is no monitoring service. A lost launcher can leave work waiting for manual recovery. Each occurrence has one attempt per run. Concurrent callbacks are supported, but run one foreground launcher per run. SQLite WAL requires a single host. PostgreSQL, dynamic expansion and in-place retries are outside this release.

## Development

```sh
uv run pytest -q
uv run ruff check
uv run ruff format --check
uv run mypy src
uv build
```

Tests run real Bash processes, initialise the Alembic schema in temporary directories and exercise concurrent callbacks. CI repeats these checks on Python 3.12, 3.13 and 3.14 and executes the example from the built wheel.
