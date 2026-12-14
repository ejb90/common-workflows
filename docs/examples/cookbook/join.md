# Collect parallel results

Two samples report cell counts. Copy both files into a later serial task under distinct names so that the total is independent of completion order. The root checks the combined result after the last task finishes.

=== "Python"

    Save as `join.py` and run `uv run python join.py`.

    ```python
    from pathlib import Path

    from common_workflows import Input, Output, Task, Workflow, conduct

    counts = {"left": 120, "right": 180}
    samples = Workflow(
        name="samples",
        mode="parallel",
        max_parallel=2,
        tasks=[
            Task(
                name="count",
                key=key,
                commands=[f"echo {cells} > cells.txt"],
                outputs=[Output(path=Path("cells.txt"), min_size=1)],
            )
            for key, cells in counts.items()
        ],
    )
    total = Task(
        name="total",
        inputs=[
            Input(
                producer=f"study/samples/{key}",
                source=Path("cells.txt"),
                destination=Path(f"{key}.txt"),
            )
            for key in counts
        ],
        commands=[
            "read -r left < left.txt",
            "read -r right < right.txt",
            "echo $((left + right)) > total.txt",
        ],
        outputs=[Output(path=Path("total.txt"), min_size=1)],
    )
    workflow = Workflow(
        name="study",
        tasks=[samples, total],
        outputs=[Output(path=Path("total/total.txt"), contains="300")],
    )

    run = conduct(workflow, jobs=2)
    assert run.status == "succeeded"
    result = run.directory / "work/study/total/total.txt"
    assert int(result.read_text()) == sum(counts.values())
    print(result.read_text().strip())
    ```

=== "YAML"

    Save as `join.yaml` and run the commands below from the checkout root.

    ```yaml
    workflow:
      name: study
      tasks:
        - name: samples
          mode: parallel
          max_parallel: 2
          tasks:
            - name: count
              key: left
              commands: ["echo 120 > cells.txt"]
              outputs: [{path: cells.txt, min_size: 1}]
            - name: count
              key: right
              commands: ["echo 180 > cells.txt"]
              outputs: [{path: cells.txt, min_size: 1}]
        - name: total
          inputs:
            - {producer: study/samples/left, source: cells.txt, destination: left.txt}
            - {producer: study/samples/right, source: cells.txt, destination: right.txt}
          commands:
            - read -r left < left.txt
            - read -r right < right.txt
            - echo $((left + right)) > total.txt
          outputs: [{path: total.txt, min_size: 1}]
      outputs: [{path: total/total.txt, contains: "300"}]
    ```

    ```sh
    uv run common-workflows conduct join.yaml --jobs 2 --directory runs/join
    cat runs/join/work/study/total/total.txt
    ```

## What to look for

Both samples must finish before `total` starts. The result is `300`. The task checks that its file has content. The root checks for `300` in the same file, using a path relative to the root directory.

To review the inputs before adding them, use [a pause boundary](restart.md) at `study/samples`.
