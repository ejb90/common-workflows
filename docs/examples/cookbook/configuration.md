# Select configuration values

Define one workflow and choose its settings from a YAML layer. The command
quotes a value as one Bash argument, and the timeout keeps its numeric type.

=== "Python"

    Save as `configuration.py` and run `uv run python configuration.py`.

    ```python
    from shlex import quote

    from common_workflows import BashScheduler, Output, Task, Workflow, resolve

    label = "quick check"
    limit = 30
    workflow = Workflow(
        name="report",
        scheduler=BashScheduler(wallclock=limit),
        tasks=[
            Task(
                name="summarize",
                commands=[f"echo {quote(label)} > message.txt"],
                outputs=[Output(path="message.txt")],
            )
        ],
    )

    steps = resolve(workflow)
    assert steps["report/summarize"].commands == ["echo 'quick check' > message.txt"]
    assert steps["report/summarize"].scheduler.wallclock == 30
    ```

=== "YAML"

    Save as `configuration.yaml` and preview with
    `uv run common-workflows conduct configuration.yaml --dry-run`.

    ```yaml
    cfg:
      label: quick check
      limit: 30
    workflow:
      name: report
      scheduler: {backend: bash, wallclock: "{{ cfg.limit }}"}
      tasks:
        - name: summarize
          commands: ["echo {{ cfg.label | shquote }} > message.txt"]
          outputs: [{path: message.txt}]
    ```

## Choose another profile

Move `cfg` into a separate file and pass it after the workflow. Later values
replace earlier values, while nested mappings merge. The workflow structure
and output contract stay fixed across these profiles. See
[YAML configuration layers](../yaml.md#configuration-values) for quoting,
literal delimiters, path rules and preview details.

Save the workflow without `cfg` as `workflow.yaml`. Its `scheduler` and
`commands` fields can still reference configuration keys. Save these two
settings files separately:

`quick.yaml`:

```yaml
cfg:
  label: quick check
  limit: 30
```

`fidelity.yaml`:

```yaml
cfg:
  label: full fidelity run
  limit: 300
```

Preview each choice, then run one in a fresh directory:

```sh
uv run --locked common-workflows conduct workflow.yaml quick.yaml --dry-run
uv run --locked common-workflows conduct workflow.yaml fidelity.yaml --dry-run
uv run --locked common-workflows conduct workflow.yaml quick.yaml --directory runs/quick
cat runs/quick/work/report/summarize/message.txt
```

The file contains `quick check`. In a JSON preview, `cfg` gives the effective
values and `config_references` maps rendered fields to their keys. The
`origins` map identifies the file that declared each field and configuration
leaf. These records are saved with the run for inspection and recovery.

For a value supplied by the submission host, put `label: {$env: CW_LABEL}` in
a settings file and set `CW_LABEL` before preview or execution. The runner
reads that named variable when it loads the specification. The value can
appear in previews, scripts and saved run data; do not use it for secrets.
