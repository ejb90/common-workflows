# Partial success

A diagnostic can use either of two cases. Let both run and require one success. The coarse case deliberately exits with code 7. Inspect the individual states before choosing a result.

=== "Python"

    Save as `partial.py` and run `uv run python partial.py`.

    ```python
    from pathlib import Path

    from common_workflows import Output, Task, Workflow, conduct, inspect_run

    workflow = Workflow(
        name="cases",
        mode="parallel",
        failure="continue",
        success="one",
        tasks=[
            Task(name="coarse", commands=["exit 7"]),
            Task(
                name="fine",
                commands=["echo 0.004 > residual"],
                outputs=[Output(path=Path("residual"), min_size=1)],
            ),
        ],
    )
    run = conduct(workflow)
    steps = inspect_run(run.directory)["steps"]
    assert run.status == "succeeded"
    assert steps["cases/coarse"]["state"] == "failed"
    assert steps["cases/coarse"]["exit_code"] == 7

    available = [
        address for address in ("cases/coarse", "cases/fine") if steps[address]["state"] == "succeeded"
    ]
    assert available == ["cases/fine"]
    result = run.directory / "work" / available[0] / "residual"
    assert float(result.read_text()) == 0.004
    print(available[0], result.read_text().strip())
    ```

=== "YAML"

    Save as `partial.yaml` and run the commands below from the checkout root.

    ```yaml
    workflow:
      name: cases
      mode: parallel
      failure: continue
      success: one
      tasks:
        - name: coarse
          commands: ["exit 7"]
        - name: fine
          commands: ["echo 0.004 > residual"]
          outputs: [{path: residual, min_size: 1}]
    ```

    ```sh
    uv run common-workflows conduct partial.yaml --directory runs/partial
    uv run common-workflows viz runs/partial --table
    cat runs/partial/work/cases/fine/residual
    ```

## What to look for

The root succeeds, `cases/coarse` fails and `cases/fine` supplies `0.004`. The CLI reports the failed child even though the overall command succeeds.

`continue` allows the other case to run. `one` evaluates the group after both cases settle. A consumer that declares both producers as required inputs still needs both to succeed. See [the policy table](../../concepts/mediation.md#decide-what-happens-after-failure) for the other combinations.
