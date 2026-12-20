# Stage model inputs from a separate directory

The catalogue keeps the model definition separate from the simulation data.
The runner resolves the source relative to the model file and stages
`examples/data/remote/grid.dat` as `inputs/grid.dat`.

```yaml title="examples/catalogue/remote/model.yaml"
--8<-- "examples/catalogue/remote/model.yaml"
```

Save the file in the checkout root and run it from there.

=== "Python"

    Save as `external.py` and run `uv run python external.py`.

    ```python
    from pathlib import Path

    from common_workflows import Suite, Task, Workflow, conduct

    template = Workflow(
        name="simulation",
        tasks=[Task(name="read", commands=['cat "$CW_MODEL_INPUTS/grid.dat" > cells'])],
    )
    workflow = Suite(name="study", workflow=template, directories=[Path("examples/catalogue")])
    run = conduct(workflow)
    assert run.status == "succeeded"
    model = run.directory / "work/study/remote"
    assert (model / "model.yaml").is_file()
    assert (model / "inputs/grid.dat").is_file()
    assert int((model / "read/cells").read_text()) == 1600
    print((model / "read/cells").read_text().strip())
    ```

=== "YAML"

    Save as `external.yaml` and run `uv run common-workflows conduct external.yaml`.

    ```yaml
    suite:
      name: study
      directories: [examples/catalogue]
      workflow:
        name: simulation
        tasks:
          - name: read
            commands: ['cat "$CW_MODEL_INPUTS/grid.dat" > cells']
    ```

## What to look for

The task writes the staged grid size, `1600`, to `cells`.
Explicit inputs replace the [default model directory copy](first.md).
The runner keeps `model.yaml` at the model workflow root and sets
`CW_MODEL_INPUTS` to its `inputs/` directory.

For a production dataset, an absolute source such as
`/prod/data/my-suite/baseline/*` works with `glob: true` and `destination: inputs`.
See [input staging](../../../guides/files.md) for copy and link options.
