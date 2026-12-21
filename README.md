# common-workflows

[![Tests and coverage](https://github.com/ejb90/common-workflows/actions/workflows/ci.yml/badge.svg)](https://github.com/ejb90/common-workflows/actions/workflows/ci.yml)
[![Documentation](https://github.com/ejb90/common-workflows/actions/workflows/pages.yml/badge.svg)](https://ejb90.github.io/common-workflows/)

Define nested serial and parallel Bash workflows in Python or YAML. Each run keeps its working files, logs, and execution history so you can inspect failures and recover work.

The experimental Slurm backend has passed isolated single-node tests and awaits site validation.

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

## Licence

No licence is currently declared.
