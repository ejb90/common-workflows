# Writing examples and docs

Keep each fenced Python example self-contained. The documentation tests run standalone Python blocks in temporary directories with a copy of `examples/`. Include assertions for the expected output.

For each [workflow example](../examples/cookbook.md), add one page under `docs/examples/cookbook/` and register it in `mkdocs.yml`. Put one complete Python example in the Python tab and the corresponding specification and shell commands in the YAML tab. Bind the root workflow to `workflow` in Python. The tests execute that script in a fresh directory, load the YAML and compare the resolved steps. Group related recipes under a topic in the **Examples** navigation and link each page from the [examples index](../examples/cookbook.md). The tests find recipes recursively and check that each appears in the navigation.

For suite recipes, define a `suite:` root or nest a suite in a workflow’s `tasks`.
Use the bundled `examples/` data and resolve search directories relative to the YAML file.

For the [composition guide](../examples/yaml.md), include the bundled YAML files as snippets to keep them aligned with the CLI tests.

Run `uv run --locked pytest -q tests/test_docs.py tests/test_examples.py` for a focused check. A strict MkDocs build checks the navigation, internal links, snippet paths and generated [API reference](../reference/index.md).

## Update a diagram

Concept diagrams use Graphviz DOT sources in `docs/diagrams/`. Install
Graphviz so that `dot` is on your path, edit the relevant source and run
`bash scripts/render-diagrams.sh` from the repository root. Commit both the
source and generated SVG. Pages embed the SVG with descriptive alternative
text, so the published site needs no Graphviz service.
