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
