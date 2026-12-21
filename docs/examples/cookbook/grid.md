# Run a parameter grid

Run a task for every pair of mesh and seed values. Each combination writes
`choice.txt` in its own directory, with up to two combinations active.

=== "Python"

    Run `uv run --locked python examples/grid.py` to execute all six cases.
    The CLI imports `workflow` from the same file for preview or execution.
    Keep the launch under the main guard because importing Python can run code
    even during a preview. Load only trusted files.

    ```python
    from common_workflows import Output, ParameterSpace, Parametrisation, Task, conduct

    workflow = ParameterSpace(
        name="study",
        template=Task(
            name="sample",
            commands=['printf "%s %s\\n" "$CW_PARAM_MESH" "$CW_PARAM_SEED" > choice.txt'],
            outputs=[Output(path="choice.txt")],
        ),
        axes={
            "mesh": Parametrisation(values=["coarse", "fine"]),
            "seed": Parametrisation(values=[1, 2, 3]),
        },
        max_parallel=2,
    )

    if __name__ == "__main__":
        run = conduct(workflow)
        assert run.status == "succeeded"
        assert (run.directory / "work/study/case-4/choice.txt").read_text() == "fine 1\n"
    ```

    ```sh
    uv run --locked common-workflows conduct --python examples/grid.py:workflow --dry-run
    uv run --locked common-workflows conduct --python examples/grid.py:workflow --spec examples/short.yaml --dry-run
    ```

=== "YAML"

    `examples/grid.yaml` uses a named task as the template.

    ```yaml
    tasks:
      sample:
        commands: ['printf "%s %s\n" "$CW_PARAM_MESH" "$CW_PARAM_SEED" > choice.txt']
        outputs: [{path: choice.txt}]

    parameter_space:
      name: study
      template: sample
      axes:
        mesh: {values: [coarse, fine]}
        seed: {values: [1, 2, 3]}
      max_parallel: 2
    ```

    ```sh
    uv run --locked common-workflows conduct --spec examples/grid.yaml --dry-run
    uv run --locked common-workflows conduct --spec examples/grid.yaml --spec examples/short.yaml --dry-run
    uv run --locked common-workflows conduct examples/grid.yaml --directory runs/grid
    cat runs/grid/work/study/case-4/choice.txt
    ```

Without the override, there are six cases and the fourth writes `fine 1`.
The last axis varies fastest. With `examples/short.yaml`, both previews
show two cases in order, `(coarse, 42)` and `(fine, 42)`. The override
replaces the seed list and keeps the mesh choices and their order.

See [YAML composition](../yaml.md#compose-a-parameter-space) for nesting
and the [API reference](../../reference/helpers.md#run-a-parameter-grid) for
bindings and snapshot details.
