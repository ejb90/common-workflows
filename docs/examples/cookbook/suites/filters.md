# Select models by name and metadata

Keep the baseline as a reference and add any model that has both
`production` and `fine` in its metadata. The files under `examples/models/`
store production status in `tags` and resolution in `mesh.resolution`.

| Model name | Tags | Mesh resolution | Selected |
| --- | --- | --- | --- |
| `baseline` | production | coarse | Yes, by name |
| `fine` | production, validation | fine | Yes, by both keywords |
| `trial` | experimental | fine | No |

Run from the checkout root. Both tabs use Python to build the suite.
The YAML tab defines the workflow template in YAML.

=== "Python"

    Save as `filters.py` and run `uv run python filters.py`.

    ```python
    from pathlib import Path

    from common_workflows import Suite, Task, Workflow, conduct

    template = Workflow(
        name="simulation",
        tasks=[Task(name="identify", commands=['echo "$CW_MODEL_NAME" > selected'])],
    )
    workflow = Suite(
        name="study",
        workflow=template,
        directories=[Path("examples/models")],
        names=["baseline"],
        keywords=["production", "fine"],
        keyword_logic="and",
        filter_logic="or",
    )
    print([model.name for model in workflow.discover()])
    selected = [model.name for model in workflow.select()]
    assert selected == ["baseline", "fine"]
    run = conduct(workflow)
    assert run.status == "succeeded"
    for name in selected:
        result = run.directory / "work/study" / name / "identify/selected"
        assert result.read_text().strip() == name
        print(name)
    ```

=== "YAML"

    Save the template as `filters.yaml`.

    ```yaml
    workflow:
      name: simulation
      tasks:
        - name: identify
          commands:
            - 'echo "$CW_MODEL_NAME" > selected'
    ```

    Save the driver as `filters.py` and run `uv run python filters.py`.

    ```python
    from pathlib import Path

    from common_workflows import Suite, conduct, load_spec

    template, _ = load_spec("filters.yaml")
    workflow = Suite(
        name="study",
        workflow=template,
        directories=[Path("examples/models")],
        names=["baseline"],
        keywords=["production", "fine"],
        keyword_logic="and",
        filter_logic="or",
    )
    print([model.name for model in workflow.discover()])
    selected = [model.name for model in workflow.select()]
    assert selected == ["baseline", "fine"]
    run = conduct(workflow)
    assert run.status == "succeeded"
    for name in selected:
        result = run.directory / "work/study" / name / "identify/selected"
        assert result.read_text().strip() == name
        print(name)
    ```

## What to look for

Discovery lists `baseline`, `fine` and `trial`. The exact name admits
`baseline`. Both keywords match `fine`. The experimental `trial` also has
fine resolution but lacks the production tag, so only two tasks run.

The name and keyword groups normally both have to match. Here
`filter_logic="or"` lets either group qualify a model. See the
[selection rules](../../../reference/index.md#discovery-and-selection)
or [stage inputs from a separate data directory](external.md).


## Try different combinations

Replace the four filter arguments in `Suite(...)` with one row below. Update
the assertion on `selected` to match. The top-level name is excluded from
the keyword search, so searching for `fine` finds both fine meshes.

| Filter arguments | Expected names |
| --- | --- |
| `names=["trial", "baseline"]` | `baseline`, `trial` in discovery order |
| `keywords=["fine"]` | `fine`, `trial` |
| `keywords=["validation", "experimental"], keyword_logic="or"` | `fine`, `trial` |
| `names=["baseline", "fine"], keywords=["coarse"]` | `baseline` |
| `keywords=["production", "experimental"]` | An empty selection raises `ValueError` before launch. |
