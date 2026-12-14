# Nested workflows

Each case needs its own mesh before it can solve. Put a serial sequence inside each parallel branch so the coarse case can solve while the fine case is still preparing its mesh. Here a simple multiplication stands in for the solver.

```text
study         parallel
├── coarse    mesh → solve
└── fine      mesh → solve
```

=== "Python"

    Save as `nested.py` and run `uv run python nested.py`.

    ```python
    from pathlib import Path

    from common_workflows import Input, Output, Task, Workflow, conduct


    def case(key: str, cells: int) -> Workflow:
        mesh = Task(
            name="mesh",
            commands=[f"echo {cells} > cells"],
            outputs=[Output(path=Path("cells"))],
        )
        solve = Task(
            name="solve",
            inputs=[Input(producer=f"study/{key}/mesh", source=Path("cells"))],
            commands=["read -r n < cells", 'echo "$((3 * n))" > unknowns'],
            outputs=[Output(path=Path("unknowns"), min_size=1)],
        )
        return Workflow(name=key, tasks=[mesh, solve])


    workflow = Workflow(name="study", mode="parallel", tasks=[case("coarse", 10), case("fine", 40)])
    run = conduct(workflow)
    assert run.status == "succeeded"
    work = run.directory / "work/study"
    assert (work / "coarse/solve/unknowns").read_text().strip() == "30"
    assert (work / "fine/solve/unknowns").read_text().strip() == "120"
    print(run.directory)
    ```

=== "YAML"

    Save as `nested.yaml` and run the commands below from the checkout root.

    ```yaml
    workflows:
      coarse:
        tasks:
          - name: mesh
            commands: ["echo 10 > cells"]
            outputs: [{path: cells}]
          - name: solve
            inputs: [{producer: study/coarse/mesh, source: cells}]
            commands: ["read -r n < cells", 'echo "$((3 * n))" > unknowns']
            outputs: [{path: unknowns, min_size: 1}]
      fine:
        tasks:
          - name: mesh
            commands: ["echo 40 > cells"]
            outputs: [{path: cells}]
          - name: solve
            inputs: [{producer: study/fine/mesh, source: cells}]
            commands: ["read -r n < cells", 'echo "$((3 * n))" > unknowns']
            outputs: [{path: unknowns, min_size: 1}]
    workflow:
      name: study
      mode: parallel
      tasks: [coarse, fine]
    ```

    ```sh
    uv run common-workflows conduct nested.yaml --directory runs/nested
    cat runs/nested/work/study/*/solve/unknowns
    ```

## What to look for

The two solves write `30` and `120`. The name `mesh` is unique within each case. Its full address identifies exactly which file to stage. Changing the fine case's producer to `study/coarse/mesh` would create an invalid dependency across parallel branches.

Compare this layout with [collecting parallel results](join.md), where a single downstream task waits for every branch.
