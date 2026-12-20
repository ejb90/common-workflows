# Search multiple directories

Before launching a large study, inspect exactly which directories the suite will read.
This example searches two catalogues and one overlapping directory. It skips
`trial` and finds `baseline` just once, even though two roots lead to it.

Save the file in the checkout root and run it from there.

=== "Python"

    Save as `discovery.py` and run `uv run python discovery.py`.

    ```python
    from pathlib import Path

    from common_workflows import Suite, Task, Workflow

    models = Path("examples/models")
    template = Workflow(name="inspect", tasks=[Task(name="list", commands=['ls "$CW_MODEL_INPUTS"'])])
    workflow = Suite(
        name="inventory",
        workflow=template,
        directories=[models, models / "baseline", Path("examples/catalogue")],
        max_depth=1,
        exclude=[".git", ".venv", "tri*"],
        follow_symlinks=False,
    )
    found = workflow.discover()
    assert [model.name for model in found] == ["baseline", "fine", "remote"]
    for model in found:
        print(model.name, model.directory)
    ```

=== "YAML"

    Save as `discovery.yaml` and run `uv run common-workflows conduct discovery.yaml --list-models`.

    ```yaml
    suite:
      name: inventory
      directories: [examples/models, examples/models/baseline, examples/catalogue]
      max_depth: 1
      exclude: [.git, .venv, "tri*"]
      follow_symlinks: false
      workflow:
        name: inspect
        tasks:
          - name: list
            commands: ['ls "$CW_MODEL_INPUTS"']
    ```

## Try changing the search

Change one setting at a time. Remove the assertion or adjust the expected names
when you do. Discovery alone creates no run directory.

| Change | Models found | Why |
| --- | --- | --- |
| Set `max_depth=0` | `baseline` | Only the explicitly listed model directory has its own `model.yaml`. |
| Set `exclude=[]` | `baseline`, `fine`, `trial`, `remote` | Every child directory is eligible. An explicit list replaces all defaults. |
| Set `directories=[models / "fine"]` | `fine` | A model directory is itself a valid search root. |

Set `follow_symlinks=True` to traverse linked directories. Discovery tracks
physical directories to stop cycles. Two different directories with the same
model name still cause an error if both are [selected](filters.md).
