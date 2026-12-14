# Reusable tasks and timeouts

Give a short test and a full run the same task definition. Set a default timeout at the root and override it for the test group. Preview the resolved settings without launching either task.

=== "Python"

    Save as `reuse.py` and run `uv run python reuse.py`.

    ```python
    from datetime import timedelta

    from common_workflows import BashScheduler, Task, Workflow, resolve

    solve = Task(name="solve", commands=["echo running"])
    short = BashScheduler(name="test", wallclock=2.5)
    normal = BashScheduler(name="normal", wallclock=timedelta(minutes=20))
    workflow = Workflow(
        name="study",
        scheduler=normal,
        tasks=[
            Workflow(name="test", scheduler=short, tasks=[solve]),
            Workflow(name="full", tasks=[solve]),
        ],
    )

    steps = resolve(workflow)
    assert steps["study/test/solve"].scheduler.wallclock == 3
    assert steps["study/full/solve"].scheduler.wallclock == 1200
    assert solve.scheduler is None
    for address in ("study/test/solve", "study/full/solve"):
        print(address, steps[address].scheduler.wallclock)
    ```

=== "YAML"

    Save as `reuse.yaml` and run the commands below from the checkout root.

    ```yaml
    schedulers:
      test: {backend: bash, wallclock: 2.5}
      normal: {backend: bash, wallclock: "00:20:00"}
    tasks:
      solve:
        commands: ["echo running"]
    workflow:
      name: study
      scheduler: normal
      tasks:
        - name: test
          scheduler: test
          tasks: [solve]
        - name: full
          tasks: [solve]
    ```

    ```sh
    uv run common-workflows conduct reuse.yaml --dry-run
    ```

## What to look for

The short task gets **3 seconds** because positive fractional seconds round up. The full task inherits **1,200 seconds**. Each profile applies separately to each inheriting task. It does not limit the combined duration of the group.

To assign a profile from a second file, see [YAML composition](../yaml.md).
