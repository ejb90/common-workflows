# Command line

The base installation includes `common-workflows`. From a checkout, prefix
each command with `uv run`. The examples use the checkout's
[YAML files](examples/yaml.md) and fresh local directories.

```sh
common-workflows --help
common-workflows conduct --help
```

Commands use Rich Click help and errors. Human-readable run summaries,
previews, diagnostics and visualizations highlight states and next actions in
an interactive terminal. The same information remains readable when colour
is unavailable; set `NO_COLOR=1` to suppress terminal colour explicitly.
JSON and JSON Lines modes stay plain for scripts. Commands that print a path
or result ID also keep that value on its own line for easy capture.

!!! warning "Local execution"
    Run only trusted specifications. Bash runs with your permissions.
    Keep the SQLite run directory on local disk and leave the foreground
    launcher running while jobs execute.

## Start a run

- [conduct](reference/cli/start.md#conduct){ #conduct }
    - [Preview submissions](reference/cli/start.md#preview-submissions){ #preview-submissions }
    - [Preview a parameter grid](reference/cli/start.md#preview-a-parameter-grid){ #preview-a-parameter-grid }
    - [Select models](reference/cli/start.md#select-models){ #select-models }
- [Live progress and debugging](reference/cli/start.md#live-progress-and-debugging){ #live-progress-and-debugging }
- [Limit time spent in task commands](reference/cli/start.md#limit-time-spent-in-task-commands){ #limit-time-spent-in-task-commands }

## Inspect a run

- [diagnose](reference/cli/inspect.md#diagnose){ #diagnose }
- [viz](reference/cli/inspect.md#viz){ #viz }
    - [Select columns and filter steps](reference/cli/inspect.md#select-columns-and-filter-steps){ #select-columns-and-filter-steps }
    - [Save a view](reference/cli/inspect.md#save-a-view){ #save-a-view }

## Control a run and export results

- [retry](reference/cli/control.md#retry){ #retry }
- [resume](reference/cli/control.md#resume){ #resume }
- [mediate](reference/cli/control.md#mediate){ #mediate }
- [reconcile](reference/cli/control.md#reconcile){ #reconcile }
- [cancel](reference/cli/control.md#cancel){ #cancel }
- [archive](reference/cli/control.md#archive){ #archive }
- [archive-result](reference/cli/control.md#archive-result){ #archive-result }
