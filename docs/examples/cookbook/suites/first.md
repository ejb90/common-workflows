# Run a workflow across models

Each directory under `examples/models/` contains a `model.yaml` and a
`cells.txt`. Run the same task for all three models, with up to two models
active at once. Each task reads its own staged copy of the cell count.

The bundled catalogue looks like this. The number beside each file is its
cell count.

```text
examples/models/
├── baseline/
│   ├── model.yaml
│   └── cells.txt       100
├── fine/
│   ├── model.yaml
│   └── cells.txt       400
└── trial/
    ├── model.yaml
    └── cells.txt       900
```

The `name` inside each `model.yaml` determines the model's address. For
example, the first model uses this definition.

```yaml title="examples/models/baseline/model.yaml"
--8<-- "examples/models/baseline/model.yaml"
```

Run from the checkout root. Both tabs use Python to build the suite.
The YAML tab defines the workflow template in YAML.

=== "Python"

    Save as `first.py` and run `uv run python first.py`.

    ```python
    from pathlib import Path

    from common_workflows import Suite, Task, Workflow, conduct

    template = Workflow(
        name="simulation",
        tasks=[Task(name="count", commands=['cat "$CW_MODEL_INPUTS/cells.txt" > count'])],
    )
    workflow = Suite(
        name="study",
        workflow=template,
        directories=[Path("examples/models")],
        max_parallel=2,
    )
    workflow.build()
    run = conduct(workflow)
    assert run.status == "succeeded"
    expected = {"baseline": 100, "fine": 400, "trial": 900}
    assert [model.name for model in workflow.tasks] == list(expected)
    for model in workflow.tasks:
        result = run.directory / "work/study" / model.name / "count/count"
        assert int(result.read_text()) == expected[model.name]
        print(model.name, result.read_text().strip())
    ```

=== "YAML"

    Save the template as `first.yaml`.

    ```yaml
    workflow:
      name: simulation
      tasks:
        - name: count
          commands:
            - 'cat "$CW_MODEL_INPUTS/cells.txt" > count'
    ```

    Save the driver as `first.py` and run `uv run python first.py`.

    ```python
    from pathlib import Path

    from common_workflows import Suite, conduct, load_spec

    template, _ = load_spec("first.yaml")
    workflow = Suite(
        name="study",
        workflow=template,
        directories=[Path("examples/models")],
        max_parallel=2,
    )
    workflow.build()
    run = conduct(workflow)
    assert run.status == "succeeded"
    expected = {"baseline": 100, "fine": 400, "trial": 900}
    assert [model.name for model in workflow.tasks] == list(expected)
    for model in workflow.tasks:
        result = run.directory / "work/study" / model.name / "count/count"
        assert int(result.read_text()) == expected[model.name]
        print(model.name, result.read_text().strip())
    ```

## What to look for

The script prints `baseline 100`, `fine 400` and `trial 900` in model order.
The task address for the first model is `study/baseline/count`. The other
models write the same filename in separate directories.

`build()` fills the suite in place. Pass that same object to `conduct`.
Next, [search multiple directories](discovery.md) or [select models by name and metadata](filters.md).
