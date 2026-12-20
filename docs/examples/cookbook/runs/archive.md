# Archive verified outputs

Keep a compact summary for review and a full backup for debugging. Both
archives use the same verified answer. Only the backup includes the solver log.

=== "Python"

    Save as `archive_example.py` and run `uv run --locked python archive_example.py`.

    ```python
    from pathlib import Path

    from common_workflows import Archive, Output, Task, Workflow, attempts, conduct

    root = Path(".common-workflows/archives")
    workflow = Workflow(
        name="study",
        tasks=[
            Task(
                name="solve",
                commands=["echo 42 > answer", "echo complete > solver.log"],
                outputs=[
                    Output(path="answer", contains="42"),
                    Output(path="solver.log", contains="complete"),
                ],
                archive=[
                    Archive(name="summary", destination=root, outputs=[Path("answer")]),
                    Archive(name="backup", destination=root),
                ],
            )
        ],
    )

    if __name__ == "__main__":
        run = conduct(workflow)
        assert run.status == "succeeded"
        [solve] = attempts(run.directory, "study/solve")
        folder = root / run.id / "study/solve" / solve["attempt"]
        assert (folder / "backup/files/solver.log").read_text().strip() == "complete"
        assert (folder / "summary/files/answer").read_text().strip() == "42"
        assert not (folder / "summary/files/solver.log").exists()
    ```

=== "YAML"

    Run `examples/archive.yaml` from the checkout root.

    ```yaml
    archives:
      summary:
        destination: .common-workflows/archives
        outputs: [answer]
      backup:
        destination: .common-workflows/archives

    workflow:
      name: study
      tasks:
        - name: solve
          commands: ["echo 42 > answer", "echo complete > solver.log"]
          outputs:
            - {path: answer, contains: "42"}
            - {path: solver.log, contains: complete}
          archive: [summary, backup]
    ```

    ```sh
    uv run --locked common-workflows conduct examples/archive.yaml --directory runs/archive
    find .common-workflows/archives -type f
    ```

Under `.common-workflows/archives/<run_id>/study/solve/<attempt>/`, look
for `summary/manifest.json` and `backup/manifest.json`. Each archive has its
own `files/answer` containing `42`. The backup also has `files/solver.log`
containing `complete`. The original files remain in the task workspace.

See [archive settings](../../../guides/files.md#archive-outputs) to select
outputs or change the destination.

## Archive by result ID

From the checkout root, publish the result in `examples/results.yaml` and
copy the result ID from the line beginning with `result  study/solve`.

```sh
uv run --locked common-workflows conduct examples/results.yaml --directory runs/archive-source
```

Use that ID in place of `RESULT_ID` below. The archive reads from the local
result store, so this command also works after `runs/archive-source` is gone.

```sh
uv run --locked common-workflows archive-result RESULT_ID \
  --result-store .common-workflows/results \
  --destination .common-workflows/archives \
  --artifact checkpoint --name checkpoint-only
```

The command prints the archive directory
`.common-workflows/archives/<result_id>/checkpoint-only/`. It contains
`files/restart.dump` and `manifest.json`. Use `--artifact frames` to select
`frames.txt` as well, or omit artifact options to copy both published artifacts.
Choose a different archive name when changing the selection. Repeating the
same command verifies the stored artifact and reuses the matching archive.
