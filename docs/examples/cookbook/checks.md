# Output checks and failure

A solver can exit successfully after writing a partial log. Require a completion marker before publishing. This example **intentionally fails** because the log contains only the first iteration.

=== "Python"

    Save as `checks.py` and run `uv run python checks.py`.

    ```python
    from pathlib import Path

    from common_workflows import Output, Task, Workflow, conduct, inspect_run

    solve = Task(
        name="solve",
        commands=["echo 'iteration 1' > solver.log"],
        outputs=[Output(path=Path("solver.log"), contains="converged")],
    )
    publish = Task(name="publish", commands=["echo published"])
    workflow = Workflow(name="study", tasks=[solve, publish])
    run = conduct(workflow)
    steps = inspect_run(run.directory)["steps"]

    assert run.status == "failed"
    assert steps["study/solve"]["exit_code"] == 0
    assert steps["study/solve"]["state"] == "failed"
    assert steps["study/publish"]["state"] == "skipped"
    print(steps["study/solve"]["detail"])
    ```

=== "YAML"

    Save as `checks.yaml` and run the commands below from the checkout root.

    ```yaml
    workflow:
      name: study
      tasks:
        - name: solve
          commands: ["echo 'iteration 1' > solver.log"]
          outputs: [{path: solver.log, contains: converged}]
        - name: publish
          commands: ["echo published"]
    ```

    ```sh
    uv run common-workflows conduct checks.yaml --directory runs/checks
    uv run common-workflows viz runs/checks --table
    ```

## What to look for

The command in `study/solve` exits with code `0`, but verification fails. Under the default stop policy, `study/publish` is skipped. The CLI returns a nonzero status for the run. Run the inspection command separately if your shell exits on errors.

Change the command to `echo converged > solver.log` and use a fresh run directory. Both steps should succeed. See [file checks](../../guides/files.md#choose-a-completion-check) for size, type and freshness requirements.
