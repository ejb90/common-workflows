# Layered configuration: phase 1

Phase 1 adds file-based `cfg` values to the ordered YAML layer loader. A
settings-only file may precede or follow a workflow file. Mappings merge
recursively using the existing override and `$remove` rules. The final merged
specification still requires exactly one workflow, suite or parameter-space
root.

The loader resolves `{{ cfg.name }}` and dotted mapping paths before model
validation. A standalone reference retains a scalar type; embedded references
produce strings. `{{{{` and `}}}}` represent literal delimiters. The only
operation is `| shquote`, restricted to commands and implemented with Bash
argument quoting. Configuration values can reference other configuration keys;
cycles, missing keys, unsupported expressions, excessive depth and excessive
rendered output fail during loading. No process environment or Python objects
are exposed to templates.

Templated input sources, suite directories and database paths are rebased
relative to the file that declares the path field. Command strings are not
rebased. File origins include configuration leaves as well as workflow fields.
The current origin map does not record the relationship between each rendered
field and the configuration key it references; that remains phase 2 work.
Python base definitions use the same renderer. Values are fixed when the run
is created, and resume uses the saved workflow snapshot.

Verification on 2026-12-21 (macOS, local filesystem):

- 55 focused specification, configuration, suite and parameter-space tests pass.
- 42 documentation tests and strict MkDocs build pass.
- Ruff check, Ruff format check and ty check pass.
- Full pytest: 591 pass, five timeout tests fail because this host has neither
  GNU `timeout` nor `gtimeout`; their command scripts exit 127. These tests do
  not exercise configuration interpolation.

No real-cluster submission or cancellation was performed.
