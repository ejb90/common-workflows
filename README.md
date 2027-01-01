# common-workflows

[![Tests and coverage](https://github.com/ejb90/common-workflows/actions/workflows/ci.yml/badge.svg)](https://github.com/ejb90/common-workflows/actions/workflows/ci.yml)
[![Documentation](https://github.com/ejb90/common-workflows/actions/workflows/pages.yml/badge.svg)](https://ejb90.github.io/common-workflows/)

Define nested serial and parallel Bash workflows in Python or YAML. Each run keeps its working files, logs, and execution history so you can inspect failures and recover work.

The Slurm backend runs tasks as jobs or arrays and supports production workflows. It has passed simulated and isolated single-node Slurm tests. Validate shared storage, accounting and site policies on your target cluster before using it there.

## Try it locally

From a checkout with Python 3.12–3.14, Bash, and [uv](https://docs.astral.sh/uv/), preview and run the bundled example. Use a fresh directory for each run.

```sh
uv sync --locked
uv run --locked common-workflows conduct examples/local.yaml --dry-run
uv run --locked common-workflows conduct examples/local.yaml --directory demo
uv run --locked common-workflows viz demo
cat demo/work/demo/total/answer.txt
```

The answer is `13`. Two parallel tasks calculate squares, then a final task adds them.

## Documentation

[Quickstart](https://ejb90.github.io/common-workflows/quickstart/) · [Concepts](https://ejb90.github.io/common-workflows/concepts/) · [Examples](https://ejb90.github.io/common-workflows/examples/cookbook/) · [Reference](https://ejb90.github.io/common-workflows/reference/) · [Contributing](docs/contributing.md)

The [configuration example](docs/examples/cookbook/configuration.md) shows
equivalent Python and YAML definitions with selectable settings files.
The [archive guide](docs/concepts/archives.md) covers publication, inspection
and restoration. The [Slurm testing guide](docs/guides/slurm-testing.md)
separates simulated checks, isolated container tests and site acceptance.

## Licence

No licence is currently declared.
