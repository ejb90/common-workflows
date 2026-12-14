# Independent parallel tasks

Run three independent grid cases with room for two at a time. Each case writes the same filename in its own working directory. Use this pattern when each result is useful on its own.

=== "Python"

    Save as `parallel.py` and run `uv run python parallel.py`.

    ```python
    from pathlib import Path

    from common_workflows import Output, Task, Workflow, conduct

    workflow = Workflow(
        name="grids",
        mode="parallel",
        max_parallel=2,
        tasks=[
            Task(
                name=name,
                commands=[f"echo {cells} > count"],
                outputs=[Output(path=Path("count"), min_size=1)],
            )
            for name, cells in [("coarse", 100), ("medium", 400), ("fine", 1600)]
        ],
    )
    run = conduct(workflow, jobs=4)
    assert run.status == "succeeded"
    for task in workflow.tasks:
        result = run.directory / "work/grids" / task.name / "count"
        print(task.name, result.read_text().strip())
    ```

=== "YAML"

    Save as `parallel.yaml` and run the commands below from the checkout root.

    ```yaml
    workflow:
      name: grids
      mode: parallel
      max_parallel: 2
      tasks:
        - name: coarse
          commands: ["echo 100 > count"]
          outputs: [{path: count, min_size: 1}]
        - name: medium
          commands: ["echo 400 > count"]
          outputs: [{path: count, min_size: 1}]
        - name: fine
          commands: ["echo 1600 > count"]
          outputs: [{path: count, min_size: 1}]
    ```

    ```sh
    uv run common-workflows conduct parallel.yaml --jobs 4 --directory runs/parallel
    uv run common-workflows viz runs/parallel --timeline
    cat runs/parallel/work/grids/*/count
    ```

## What to look for

The three files contain `100`, `400` and `1600`. In the timeline, the third task becomes ready only after one of the first two settles. The order of completion can vary.

`max_parallel` limits active children of this group. The launcher's `jobs` limit applies across the whole run, including staging and verification. To compute one total, [add a serial reduction](join.md).
