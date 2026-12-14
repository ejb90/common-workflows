# Serial pipelines

Prepare a cell count, then double it. The default serial order makes the second task wait for the first. An explicit input copies the file into the second task’s directory and renames it.

=== "Python"

    Save as `serial.py` and run `uv run python serial.py`.

    ```python
    from pathlib import Path

    from common_workflows import Input, Output, Task, Workflow, conduct

    prepare = Task(
        name="prepare",
        commands=["echo 21 > cells.txt"],
        outputs=[Output(path=Path("cells.txt"), min_size=1)],
    )
    double = Task(
        name="double",
        inputs=[Input(producer="grid/prepare", source=Path("cells.txt"), destination=Path("n"))],
        commands=["read -r n < n", 'echo "$((2 * n))" > answer'],
        outputs=[Output(path=Path("answer"), contains="42")],
    )
    workflow = Workflow(name="grid", tasks=[prepare, double])
    run = conduct(workflow)
    assert run.status == "succeeded"
    answer = run.directory / "work/grid/double/answer"
    assert answer.read_text().strip() == "42"
    print(answer.read_text().strip())
    ```

=== "YAML"

    Save as `serial.yaml` and run the commands below from the checkout root.

    ```yaml
    workflow:
      name: grid
      tasks:
        - name: prepare
          commands: ["echo 21 > cells.txt"]
          outputs: [{path: cells.txt, min_size: 1}]
        - name: double
          inputs:
            - {producer: grid/prepare, source: cells.txt, destination: n}
          commands:
            - read -r n < n
            - echo "$((2 * n))" > answer
          outputs: [{path: answer, contains: "42"}]
    ```

    ```sh
    uv run common-workflows conduct serial.yaml --directory runs/serial
    cat runs/serial/work/grid/double/answer
    ```

## What to look for

The answer is `42`. The two commands in `double` share a Bash session. The variable `n` survives between commands, but variables from `prepare` would not.

Try changing the expected text to `43`. The command still exits successfully, but the [output check](checks.md) fails. See [inputs and outputs](../../guides/files.md) for directory copies and links.
