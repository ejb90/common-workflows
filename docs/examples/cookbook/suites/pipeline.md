# Pass files between model tasks

Extend [your first suite](first.md) with a second task. Each model reads its
own cell count and doubles it. Declare the producer once as `mesh/read`.
The suite rewrites that address for each copy of the workflow.

=== "Python"

    Save this as `pipeline.py` and run `uv run python pipeline.py` from the checkout root.

    ```python
    from common_workflows import Input, Output, Suite, Task, Workflow, conduct

    template = Workflow(
        name="mesh",
        tasks=[
            Task(
                name="read",
                commands=['cat "$CW_MODEL_INPUTS/cells.txt" > count'],
                outputs=[Output(path="count", min_size=1)],
            ),
            Task(
                name="double",
                inputs=[Input(producer="mesh/read", source="count")],
                commands=["read -r n < count", "echo $((2 * n)) > result"],
                outputs=[Output(path="result", min_size=1)],
            ),
        ],
    )
    workflow = Suite(name="study", workflow=template, directories=["examples/models"])
    run = conduct(workflow)
    assert run.status == "succeeded"

    for model, expected in {"baseline": 200, "fine": 800, "trial": 1800}.items():
        result = run.directory / "work/study" / model / "double/result"
        actual = int(result.read_text())
        assert actual == expected
        print(model, actual)
    ```

=== "YAML"

    Save the model workflow as `pipeline.yaml` in the checkout root.

    ```yaml
    workflow:
      name: mesh
      tasks:
        - name: read
          commands: ['cat "$CW_MODEL_INPUTS/cells.txt" > count']
          outputs: [{path: count, min_size: 1}]
        - name: double
          inputs: [{producer: mesh/read, source: count}]
          commands: ["read -r n < count", "echo $((2 * n)) > result"]
          outputs: [{path: result, min_size: 1}]
    ```

    Python loads the template and builds the suite. Save this as `pipeline.py`
    beside the YAML file and run `uv run python pipeline.py` from the checkout root.

    ```python
    from common_workflows import Input, Output, Suite, Task, Workflow, conduct, load_spec

    template, _ = load_spec("pipeline.yaml")
    workflow = Suite(name="study", workflow=template, directories=["examples/models"])
    run = conduct(workflow)
    assert run.status == "succeeded"

    for model, expected in {"baseline": 200, "fine": 800, "trial": 1800}.items():
        result = run.directory / "work/study" / model / "double/result"
        actual = int(result.read_text())
        assert actual == expected
        print(model, actual)
    ```

The script prints `baseline 200`, `fine 800` and `trial 1800`. For example,
`study/fine/double` receives its `count` from `study/fine/read`. It can start
as soon as that producer succeeds, even if other models are still preparing.
