# Retry from a checkpoint

A solver reads a mesh, saves progress and exits with code 75. Its retry reads that
checkpoint, finishes the calculation and writes the required answer. Both
attempts belong to the same task in the same run.

=== "Python"

    Save as `retry_example.py` and run `uv run --locked python retry_example.py`.

    ```python
    from pathlib import Path

    from common_workflows import (
        CheckpointInput,
        Input,
        Output,
        Retry,
        RetryOn,
        Task,
        Workflow,
        attempts,
        conduct,
    )

    workflow = Workflow(
        name="study",
        tasks=[
            Task(name="mesh", commands=["echo 40 > grid"], outputs=[Output(path="grid")]),
            Task(
                name="solve",
                inputs=[Input(producer="study/mesh", source="grid")],
                commands=["cat grid > restart.dump", "exit 75"],
                checkpoints={"progress": Output(path="restart.dump", min_size=1)},
                retry=Retry(
                    max_attempts=2,
                    on=RetryOn(exit_codes=[75]),
                    inputs=[CheckpointInput(checkpoint="progress", destination="seed")],
                    commands=["read -r n < seed", 'echo "$((n + 2))" > answer'],
                ),
                outputs=[Output(path="answer", contains="42")],
            ),
        ],
    )

    if __name__ == "__main__":
        run = conduct(workflow)
        assert run.status == "succeeded"
        first, second = attempts(run.directory, "study/solve")
        assert [first["exit_code"], second["exit_code"]] == [75, 0]
        assert not (Path(second["workspace"]) / "grid").exists()
        assert first["attempt"] != second["attempt"]
        assert (Path(first["workspace"]) / "restart.dump").read_text() == "40\n"
        assert (Path(second["workspace"]) / "answer").read_text() == "42\n"
    ```

=== "YAML"

    Use `examples/retry.yaml` from the checkout root. Quote `"on"` so
    YAML parsers treat it as a field name.

    ```yaml
    workflow:
      name: study
      tasks:
        - name: mesh
          commands: ["echo 40 > grid"]
          outputs: [{path: grid}]
        - name: solve
          inputs: [{producer: study/mesh, source: grid}]
          commands: ["cat grid > restart.dump", "exit 75"]
          checkpoints:
            progress: {path: restart.dump, min_size: 1}
          retry:
            max_attempts: 2
            "on": {exit_codes: [75]}
            inputs: [{checkpoint: progress, destination: seed}]
            commands: ["read -r n < seed", 'echo "$((n + 2))" > answer']
          outputs: [{path: answer, contains: "42"}]
    ```

    ```sh
    uv run --locked common-workflows conduct examples/retry.yaml --directory runs/retry
    uv run --locked common-workflows viz runs/retry --attempts
    cat runs/retry/work/study/solve/answer
    ```

The mesh runs once. The answer is `42`. The first attempt retains exit code 75 and its own
`restart.dump`. The second receives a verified copy named `seed`.
`max_attempts: 2` allows one retry because it counts the initial attempt.

A checkpoint is useful even when the solver fails. A
[simulation result](results.md) is published only after successful output
verification. See [retry policy](../../../guides/recovery.md#retry-a-failed-task)
for missing checkpoints and manual recovery.
