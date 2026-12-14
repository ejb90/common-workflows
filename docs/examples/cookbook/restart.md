# Pause and resume

Inspect a prepared grid before committing to a solve. Choose a stop boundary when launching, then resume the same run after reviewing the file. The boundary belongs to the run, so the workflow definition can also run straight through.

=== "Python"

    Save as `restart.py` and run `uv run python restart.py`.

    ```python
    from pathlib import Path

    from common_workflows import Input, Output, Task, Workflow, conduct, resume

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
    run = conduct(workflow, stop_after="case/mesh")
    assert run.status == "paused"
    work = run.directory / "work/case"
    assert (work / "mesh/cells").read_text().strip() == "256"
    assert not (work / "solve").exists()

    finished = resume(run.directory)
    assert finished.id == run.id
    assert finished.status == "succeeded"
    print((work / "solve/result").read_text().strip())
    ```

=== "YAML"

    Save as `restart.yaml` and run the commands below from the checkout root.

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
    uv run common-workflows conduct restart.yaml --directory runs/restart --stop-after case/mesh
    cat runs/restart/work/case/mesh/cells
    uv run common-workflows resume runs/restart
    cat runs/restart/work/case/solve/result
    ```

## What to look for

The grid and the final result both contain `256`. Resume uses the saved specification and checks completed work before advancing. Editing the grid during the pause invalidates the recorded evidence.

To change the solver commands while keeping a verified grid, [fork the run](../../guides/recovery.md#reuse-an-expensive-preparation-step).
