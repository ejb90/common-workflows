# Stage and check files

Stage every matching sample into one directory and rename the header to
`config/title`. The task combines the files and requires a completion marker
near the end of the report.

=== "Python"

    ```python
    from pathlib import Path

    from common_workflows import Input, MtimeCheck, Output, Task, Workflow, conduct

    samples = Path("samples")
    samples.mkdir(exist_ok=True)
    (samples / "header").write_text("report\n")
    (samples / "a.txt").write_text("ready\n")
    (samples / "b.txt").write_text("finished\n")

    workflow = Workflow(
        name="report",
        tasks=[
            Task(
                name="collect",
                inputs=[
                    Input(source="samples/header", destination="config/title"),
                    Input(source="samples/*.txt", glob=True, destination="input", permissions="0640"),
                ],
                commands=["cat config/title input/*.txt > result.txt"],
                outputs=[
                    Output(
                        path="result.txt",
                        min_size=22,
                        max_size=30,
                        contains=["finished", "converged"],
                        contains_rule="any",
                        tail_bytes=12,
                        mtime=MtimeCheck(operator="gt", timestamp_ns=0),
                    ),
                ],
            )
        ],
    )
    run = conduct(workflow)
    assert run.status == "succeeded"
    assert (run.directory / "work/report/collect/result.txt").read_text().endswith("finished\n")
    ```

=== "YAML"

    Save this specification as `report.yaml`.

    ```yaml
    workflow:
      name: report
      tasks:
        - name: collect
          inputs:
            - source: samples/header
              destination: config/title
            - source: "samples/*.txt"
              glob: true
              destination: input
              permissions: "0640"
          commands: ["cat config/title input/*.txt > result.txt"]
          outputs:
            - path: result.txt
              min_size: 22
              max_size: 30
              contains: [finished, converged]
              contains_rule: any
              tail_bytes: 12
              mtime: {operator: gt, timestamp_ns: 0}
    ```

    Create the inputs beside `report.yaml` and run the workflow.

    ```sh
    mkdir -p samples
    printf 'report\n' > samples/header
    printf 'ready\n' > samples/a.txt
    printf 'finished\n' > samples/b.txt
    uv run --locked common-workflows conduct report.yaml --directory runs/report
    cat runs/report/work/report/collect/result.txt
    ```

See [Inputs and outputs](../../guides/files.md) for the full set of options.
