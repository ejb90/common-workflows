# Rich Click presentation

The command tree uses Rich Click for help and errors. Human views use Rich for
run states, diagnostics, compact previews, reconciliation and visualization.
JSON and JSON Lines modes, exported paths and receipt output remain plain.
Long diagnostic paths retain their full text even when the terminal is narrow.
Command help describes every argument and option. The positional `YAML_FILES`
and repeated `--spec` are equivalent ordered YAML layers and cannot be mixed;
`--python` supplies an optional Python base. The verbose flag no longer appears
as an integer-valued option in Rich Click help.

The sibling CLI review found Rich Click already in `common-analysis` and
`common-qa`. `common-tools` has no CLI. `common-models` had an argparse shell;
its staged commands were migrated to Rich Click while retaining exit code 2.

Verification: focused `common-workflows` CLI tests passed (57 tests), and the
strict documentation build, Ruff lint and format checks, and ty passed. The
full suite had 572 passes and 8 failures: three old Click error-text
assertions (subsequently updated and passing in the focused suite), plus five
timeout tests on a host without a `timeout` executable. The `common-models`
CLI suite passed (8 tests) after its lockfile update.
