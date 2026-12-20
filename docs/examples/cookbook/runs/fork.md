# Fork from a verified result

Suppose a mesh takes hours to generate and you want to rerun just the solver.
This small case makes reuse visible by giving the solver a declared dependency
on the mesh. A fork creates a new run and retains the original result.

=== "Python"

    Save as `fork.py` and run `uv run python fork.py` from the checkout root.

    ```python
    from pathlib import Path

    from common_workflows import Input, Output, Task, Workflow, conduct, inspect_run

    workflow = Workflow(
        name="case",
        tasks=[
            Task(name="mesh", commands=["echo 256 > cells"], outputs=[Output(path=Path("cells"))]),
            Task(
                name="solve",
                inputs=[Input(producer="case/mesh", source=Path("cells"))],
                commands=["cat cells > result"],
                outputs=[Output(path=Path("result"), min_size=1)],
            ),
        ],
    )
    first = conduct(workflow)
    assert first.status == "succeeded"
    before = inspect_run(first.directory)
    fork = conduct(workflow, prior=first.directory, start_at="case/solve")
    assert fork.status == "succeeded" and fork.id != first.id
    assert inspect_run(first.directory) == before
    for run in (first, fork):
        result = run.directory / "work/case/solve/result"
        assert result.read_text().strip() == "256"
        print(run.id, result)
    ```

=== "YAML"

    Save as `fork.yaml` and run the commands below from the checkout root.

    ```yaml
    workflow:
      name: case
      tasks:
        - name: mesh
          commands: ["echo 256 > cells"]
          outputs: [{path: cells}]
        - name: solve
          inputs: [{producer: case/mesh, source: cells}]
          commands: ["cat cells > result"]
          outputs: [{path: result, min_size: 1}]
    ```

    ```sh
    uv run common-workflows conduct --spec fork.yaml --directory runs/original
    uv run common-workflows conduct --spec fork.yaml --prior runs/original --start-at case/solve --directory runs/fork
    cat runs/original/work/case/solve/result runs/fork/work/case/solve/result
    ```

## What to look for

Both files contain `256`. The fork validates the mesh inputs and outputs and
copies the verified prerequisite into its new workspace. If the mesh definition
changes, start at `case/mesh` instead. To continue a paused run under the same
ID, use [pause and resume](../restart.md).
