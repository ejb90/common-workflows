# Preview a Slurm array

Ready task siblings under one parallel workflow can share a Slurm array when
they use the same profile. The runner freezes an index map before submission,
so completing elements out of order does not change which task an index
represents. Here we preview three elements without contacting a scheduler.

=== "Python"

    ```python
    from common_workflows import Output, SlurmScheduler, Task, Workflow, resolve

    profile = SlurmScheduler(
        name="short",
        wallclock=300,
        array=True,
        max_array_size=100,
        array_parallelism=2,
    )
    cases = Workflow(
        name="cases",
        mode="parallel",
        scheduler=profile,
        tasks=[
            Task(
                name=name,
                commands=[f"echo {value} > result"],
                outputs=[Output(path="result")],
            )
            for name, value in [("small", 10), ("medium", 20), ("large", 30)]
        ],
    )
    workflow = Workflow(name="study", tasks=[cases])
    steps = resolve(workflow)
    assert len(steps) == 5
    assert all(step.scheduler == profile for step in steps.values() if step.name != "study")
    print(profile.sbatch_args())
    ```

=== "YAML"

    ```yaml
    schedulers:
      short:
        backend: slurm
        wallclock: 300
        array: true
        max_array_size: 100
        array_parallelism: 2

    workflow:
      name: study
      tasks:
        - name: cases
          mode: parallel
          scheduler: short
          tasks:
            - name: small
              commands: ["echo 10 > result"]
              outputs: [{path: result}]
            - name: medium
              commands: ["echo 20 > result"]
              outputs: [{path: result}]
            - name: large
              commands: ["echo 30 > result"]
              outputs: [{path: result}]
    ```

Save the YAML above as `array-preview.yaml` to preview its three array
elements offline.

```sh
uv run --locked common-workflows conduct array-preview.yaml --dry-run --compact
```

The array holds independent tasks under one parallel parent. A serial parent,
different scheduler profile, or different resource request creates a separate
submission. See [Slurm arrays](../../../concepts/schedulers.md#arrays) and
the [Slurm pilot guide](../../../guides/slurm.md).
