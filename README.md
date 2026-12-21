<p align="center">
  <img src="docs/assets/logo.svg" width="72" height="72" alt="common-workflows logo">
</p>

# common-workflows

[![Checks](https://github.com/ejb90/common-workflows/actions/workflows/ci.yml/badge.svg)](https://github.com/ejb90/common-workflows/actions/workflows/ci.yml)
[![Documentation](https://github.com/ejb90/common-workflows/actions/workflows/pages.yml/badge.svg)](https://ejb90.github.io/common-workflows/)

common-workflows composes nested serial and parallel Bash tasks from Python or YAML. Runs retain logs and execution history for inspection and recovery. Slurm support is experimental. It has passed isolated single-node tests and awaits site validation.

Part of the [Common Tools suite](https://ejb90.github.io/common-tools/).

## Quick start

From a checkout with Python 3.12+, Bash and [uv](https://docs.astral.sh/uv/), preview the included workflow.

```sh
uv sync --locked
uv run --locked common-workflows conduct --spec examples/local.yaml --dry-run
uv run --locked common-workflows conduct --spec examples/local.yaml --directory demo
uv run --locked common-workflows viz demo
uv run --locked common-workflows diagnose demo --step demo/total
```

[Select columns and filter steps](docs/cli.md#select-columns-and-filter-steps)
in the tree or table. To preview Slurm array candidates offline, use
[`conduct --dry-run --compact`](docs/cli.md#preview-submissions).

Use a new directory for each run. Review commands before running them, since they execute with your permissions.

For long transfers, [schedule an archive task](docs/examples/cookbook/runs/archive-step.md)
with its own wallclock and run it alongside analysis. You can also
[archive outputs during verification](docs/examples/cookbook/runs/archive.md)
or [export stored artifacts by result ID](docs/cli.md#archive-result).

To [retry a failed solver](docs/examples/cookbook/runs/retry.md), configure
a retry limit and select the checkpoint files the next attempt needs.
Use `common-workflows viz DIRECTORY --attempts` to inspect the history.

To [continue a simulation from a result ID](docs/examples/cookbook/runs/results.md),
publish selected restart files and staged inputs to a local store. A later run
can use these files even if the original run directory is unavailable.

Each run stores its history in `run.sqlite` by default. To choose a separate
local file, see [database configuration](docs/concepts/database.md).

Run a workflow across model directories with a [YAML suite](examples/suite.yaml)
or the [Python Suite helper](docs/reference/index.md#run-a-suite-of-models).
Each selected model gets its own workspace and shares the suite's run history.
Use Python [task parametrisation](docs/reference/index.md#expand-a-task-with-parameters)
to vary one axis or a [parameter grid](docs/examples/cookbook/grid.md) in Python or YAML
to run a task or workflow for every combination of several axes.

```sh
uv run --locked common-workflows conduct examples/suite.yaml --keyword production --list-models
uv run --locked common-workflows conduct examples/suite.yaml --name fine --dry-run
uv run --locked common-workflows conduct examples/suite.yaml --name fine --directory study
```

[Try the suite examples](docs/examples/cookbook.md#model-suites) with the bundled
models, from selecting cases to combining their results.

Add `-v` for live progress or `-vv` for debug output on stderr. See
[diagnostics](docs/cli.md#diagnose) for offline reports and JSON exports.
The CLI uses Rich Click help and highlights run states in interactive terminals.
Set `NO_COLOR=1` for plain output; JSON modes remain suitable for scripts.

## Documentation

[Read the documentation](https://ejb90.github.io/common-workflows/)

[Quickstart](https://ejb90.github.io/common-workflows/quickstart/) · [Examples](https://ejb90.github.io/common-workflows/examples/cookbook/) · [Slurm pilot](https://ejb90.github.io/common-workflows/guides/slurm/)

## Development

Run the documentation build and checks from the repository root.

```sh
uv run --locked --group docs mkdocs build --strict
uv run --locked --group nox nox
```

Nox runs pytest on Python 3.12, 3.13 and 3.14 in parallel using separate
environments and `uv.lock`. To run just one version, select a session
with `-s tests-3.12`.

Run the shared scenarios with local Bash and simulated Slurm using `uv run --locked pytest -v tests/test_workflows.py`. Run them on a disposable Slurm cluster with `bash integration/slurm/run.sh`. For interactive development, see [the persistent Docker guide](docs/guides/development.md#keep-slurm-running-while-editing). No host Slurm installation is required.

## Contributing

See the [contributing guide](https://github.com/ejb90/common-tools/blob/main/CONTRIBUTING.md).

## Licence

No licence is currently declared.
