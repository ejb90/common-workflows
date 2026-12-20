# Continue a simulation from a result ID

Run three short simulations. The first starts at zero and adds two. Each
continuation reads the previous checkpoint, advances by two and appends a
frame to a private copy of the visualisation history. The checkpoint and
frame history stand in for a solver's restart dump and visualisation files.

=== "Python"

    Save as `chain.py` and run `uv run --locked python chain.py` from the
    checkout root. Each call to `conduct` creates a separate run.

    ```python
    from pathlib import Path

    from common_workflows import (
        Input,
        LocalResultStore,
        Output,
        Restart,
        Result,
        Task,
        Workflow,
        conduct,
    )

    root = Path(".common-workflows/results")


    def simulation(parent=None):
        solve = Task(
            name="solve",
            inputs=[Input(source="examples/data/increment.txt")] if parent is None else [],
            restart=Restart(result=parent) if parent is not None else None,
            commands=[
                "read -r step < increment.txt",
                "value=0",
                "if test -f restart.dump; then read -r value < restart.dump; fi",
                'echo "$((value + step))" > restart.dump',
                "cat restart.dump >> frames.txt",
            ],
            outputs=[Output(path="restart.dump"), Output(path="frames.txt")],
            result=Result(
                name="sample",
                artifacts={"checkpoint": "restart.dump", "frames": "frames.txt"},
            ),
        )
        return Workflow(name="study", result_store=root, tasks=[solve])


    workflow = simulation()

    if __name__ == "__main__":
        store = LocalResultStore(root)
        parent = None
        for expected in ("2\n", "2\n4\n", "2\n4\n6\n"):
            run = conduct(simulation(parent))
            assert run.status == "succeeded"
            result = store.verify(run.results["study/solve"])
            assert result.parent_id == parent
            frames = run.directory / "work/study/solve/frames.txt"
            assert frames.read_text() == expected
            print(result.id, frames.read_text().splitlines())
            parent = result.id
    ```

=== "YAML"

    Use the bundled `examples/results.yaml` or save this equivalent first
    run as `chain.yaml` in the checkout root. The input path is relative
    to the YAML file.

    ```yaml
    tasks:
      solve:
        inputs: [{source: examples/data/increment.txt}]
        commands:
          - read -r step < increment.txt
          - 'value=0'
          - 'if test -f restart.dump; then read -r value < restart.dump; fi'
          - 'echo "$((value + step))" > restart.dump'
          - cat restart.dump >> frames.txt
        outputs: [{path: restart.dump}, {path: frames.txt}]
        result:
          name: sample
          artifacts: {checkpoint: restart.dump, frames: frames.txt}

    workflow:
      name: study
      result_store: .common-workflows/results
      tasks: [solve]
    ```

    Run these commands in Bash from the checkout root. At each prompt
    paste the result ID printed for `study/solve` by the preceding run.
    The extra YAML layer clears the external input list so each continuation
    inherits the saved `increment.txt` along with the checkpoint and frames.

    ```sh
    uv run --locked common-workflows conduct examples/results.yaml --directory runs/first
    for run in second third; do
        read -rp "Previous result ID: " parent
        cat > "runs/$run.yaml" <<EOF
    tasks:
      solve:
        inputs: []
        restart:
          result: "$parent"
    EOF
        uv run --locked common-workflows conduct examples/results.yaml "runs/$run.yaml" \
            --directory "runs/$run" || break
    done
    cat runs/third/work/study/solve/frames.txt
    cat runs/first/work/study/solve/frames.txt
    ```

The third history contains `2`, `4` and `6` on separate lines. The first
still contains only `2`. All three results have the name `sample` and
different IDs. Keep the result store when moving or retiring run directories.

To start a fresh frame history, specify `artifacts=["checkpoint"]` in
`Restart` or `artifacts: [checkpoint]` under `restart` in the YAML layer.
The solver still receives the previous checkpoint and the input increment.
See [simulation results](../../../concepts/restarts.md#simulation-results)
for input overrides and verification.
