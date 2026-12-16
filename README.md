<p align="center">
  <img src="docs/assets/logo.svg" width="72" height="72" alt="common-workflows logo">
</p>

# common-workflows

[![Checks](https://github.com/ejb90/common-workflows/actions/workflows/ci.yml/badge.svg)](https://github.com/ejb90/common-workflows/actions/workflows/ci.yml)
[![Documentation](https://github.com/ejb90/common-workflows/actions/workflows/pages.yml/badge.svg)](https://ejb90.github.io/common-workflows/)

common-workflows composes nested serial and parallel Bash tasks from Python or YAML. Runs retain logs and execution history for inspection and recovery. Slurm support is experimental and awaits live cluster validation.

Part of the [Common Tools suite](https://ejb90.github.io/common-tools/).

## Quick start

From a checkout with Python 3.12+, Bash and [uv](https://docs.astral.sh/uv/), preview the included workflow.

```sh
uv sync --locked
uv run --locked common-workflows conduct examples/local.yaml --dry-run
uv run --locked common-workflows conduct examples/local.yaml --directory demo
uv run --locked common-workflows viz demo
```

Use a new directory for each run. Review commands before running them, since they execute with your permissions.

## Documentation

[Read the documentation](https://ejb90.github.io/common-workflows/)

[Quickstart](https://ejb90.github.io/common-workflows/quickstart/) · [Examples](https://ejb90.github.io/common-workflows/examples/cookbook/) · [Slurm pilot](https://ejb90.github.io/common-workflows/guides/slurm/)

## Development

Run the documentation build and checks from the repository root.

```sh
uv run --locked --group docs mkdocs build --strict
uv run --locked pytest -q
```

## Contributing

See the [contributing guide](https://github.com/ejb90/common-tools/blob/main/CONTRIBUTING.md).

## Licence

No licence is currently declared.
