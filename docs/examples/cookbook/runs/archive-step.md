# Schedule an archive step

Run `solve` first, then archive its verified output while the next task
reads it. The top-level workflow is serial. Once `solve` succeeds, the
parallel group can run both tasks concurrently when two job slots are available.

=== "Python"

    Save as `archive_step.py` and run `uv run --locked python archive_step.py`.

    ```python
    from pathlib import Path

    from common_workflows import Archive, BashScheduler, Input, Output, Task, Workflow, conduct

    profile = Archive(name="backup", destination=Path("archives"), outputs=[Path("answer")])
    workflow = Workflow(
        name="study",
        tasks=[
            Task(name="solve", commands=["echo 42 > answer"], outputs=[Output(path="answer")]),
            Workflow(
                name="after",
                mode="parallel",
                tasks=[
                    Task(
                        name="save",
                        archive_from="study/solve",
                        archive=profile,
                        scheduler=BashScheduler(name="archive", wallclock=120),
                    ),
                    Task(
                        name="analyse",
                        inputs=[Input(producer="study/solve", source="answer")],
                        commands=["cat answer > report"],
                        outputs=[Output(path="report")],
                    ),
                ],
            ),
        ],
    )

    if __name__ == "__main__":
        run = conduct(workflow, directory=Path("runs/archive-step"), jobs=2)
        assert run.status == "succeeded"
    ```

=== "YAML"

    Save as `archive-step.yaml`.

    ```yaml
    schedulers:
      archive:
        backend: bash
        wallclock: 120

    archives:
      backup:
        destination: archives
        outputs: [answer]

    workflow:
      name: study
      tasks:
        - name: solve
          commands: ["echo 42 > answer"]
          outputs: [{path: answer}]
        - name: after
          mode: parallel
          tasks:
            - name: save
              archive_from: study/solve
              archive: backup
              scheduler: archive
            - name: analyse
              inputs: [{producer: study/solve, source: answer}]
              commands: ["cat answer > report"]
              outputs: [{path: report}]
    ```

    ```sh
    uv run --locked common-workflows conduct archive-step.yaml --directory runs/archive-step --jobs 2
    ```

The archive task uses its own scheduler and can be retried independently of
`solve`. It publishes under
`archives/<run_id>/study/solve/<producer_attempt>/backup/`, using the
producer's address and successful attempt.

Inspect the archive path and any failure details on `save`.

```sh
uv run --locked common-workflows diagnose runs/archive-step --step study/after/save
```
