# Development

From the checkout root, install the locked dependencies and build the documentation.

```sh
uv sync --locked --group docs
uv run --locked --group docs mkdocs build --strict
uv run --locked --group docs mkdocs serve
```

Open the local address printed by MkDocs. Changes to pages in `docs/` trigger a rebuild. The site uses the Common Tools Material theme, with the navigation in `mkdocs.yml` and shared styling in `docs/stylesheets/extra.css`.

## Follow a task through the code

| Question | Module in `src/common_workflows/` | What to look for |
| --- | --- | --- |
| How do Python and YAML reach the same tree? | `specification.py`, `models.py` | Overlay files, resolve references and validate step placements |
| What happens when a run starts? | `api.py`, `store.py` | Validate restart boundaries, snapshot the specification and create the run database |
| Which step can run next? | `engine.py` | Apply policies and propagate child outcomes to ancestors |
| How does an action start? | `store.py`, `local.py` | Claim a pending step in SQLite, commit, then dispatch outside the transaction |
| How does a task finish? | `local.py`, `files.py` | Save the exit receipt, mediate the result and verify declared outputs |
| How are Slurm jobs submitted? | `arrays.py`, `batch.py`, `slurm.py` | Freeze eligible siblings, submit once and reconcile each result against scheduler evidence |
| What does the operator see? | `cli.py` | Format states, events and diagnostics for the terminal |

For example, when a command exits with zero, the callback requests verification. A missing required file can still fail the task. A repeated callback sees the updated state and leaves the existing decision in place. The [recovery guide](recovery.md) explains how to inspect this evidence.

## Check a change

```sh
uv run --locked pytest -q
uv run --locked ruff check
uv run --locked ruff format --check
uv run --locked mypy src
uv build
```

Keep each fenced Python example self-contained. The documentation tests run standalone Python blocks in temporary directories with a copy of `examples/`. Include assertions for the expected output.

For each [workflow example](../examples/cookbook.md), add one page under `docs/examples/cookbook/` and register it in `mkdocs.yml`. Put one complete Python example in the Python tab and the corresponding specification and shell commands in the YAML tab. Bind the root workflow to `workflow` in Python. The tests execute that script in a fresh directory, load the YAML and compare the resolved steps. For the [composition guide](../examples/yaml.md), include the bundled YAML files as snippets to keep them aligned with the CLI tests.

Run `uv run --locked pytest -q tests/test_docs.py tests/test_examples.py` for a focused check. A strict MkDocs build checks the navigation, internal links, snippet paths and generated [API reference](../reference/index.md).
