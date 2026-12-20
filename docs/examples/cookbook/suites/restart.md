# Pause a suite before combining results

Put [a suite](first.md) inside a serial study. Select two models and pause
after the whole suite finishes. Check both counts before allowing the final
task to add them.

=== "Python"

    Save this as `restart.py` and run `uv run python restart.py` from the checkout root.

    ```python
    from common_workflows import Input, Output, Suite, Task, Workflow, conduct, resume

    template = Workflow(
        name="mesh",
        tasks=[
            Task(
                name="read",
                commands=['cat "$CW_MODEL_INPUTS/cells.txt" > count'],
                outputs=[Output(path="count", min_size=1)],
            )
        ],
    )
    names = ["baseline", "fine"]
    cases = Suite(name="cases", workflow=template, directories=["examples/models"], names=names)
    total = Task(
        name="total",
        inputs=[
            Input(producer=f"study/cases/{name}/read", source="count", destination=name)
            for name in names
        ],
        commands=["read -r a < baseline", "read -r b < fine", "echo $((a + b)) > result"],
        outputs=[Output(path="result", min_size=1)],
    )
    workflow = Workflow(name="study", tasks=[cases, total])
    run = conduct(workflow, stop_after="study/cases")
    assert run.status == "paused"
    work = run.directory / "work/study"
    assert not (work / "total").exists()
    assert [int((work / "cases" / name / "read/count").read_text()) for name in names] == [100, 400]

    finished = resume(run.directory)
    assert finished.id == run.id and finished.status == "succeeded"
    result = (work / "total/result").read_text().strip()
    assert result == "500"
    print(result)
    ```

=== "YAML"

    Save the model workflow as `restart.yaml` in the checkout root.

    ```yaml
    workflow:
      name: mesh
      tasks:
        - name: read
          commands: ['cat "$CW_MODEL_INPUTS/cells.txt" > count']
          outputs: [{path: count, min_size: 1}]
    ```

    Python loads the template and builds the suite. Save this as `restart.py`
    beside the YAML file and run `uv run python restart.py` from the checkout root.

    ```python
    from common_workflows import Input, Output, Suite, Task, Workflow, conduct, resume, load_spec

    template, _ = load_spec("restart.yaml")
    names = ["baseline", "fine"]
    cases = Suite(name="cases", workflow=template, directories=["examples/models"], names=names)
    total = Task(
        name="total",
        inputs=[
            Input(producer=f"study/cases/{name}/read", source="count", destination=name)
            for name in names
        ],
        commands=["read -r a < baseline", "read -r b < fine", "echo $((a + b)) > result"],
        outputs=[Output(path="result", min_size=1)],
    )
    workflow = Workflow(name="study", tasks=[cases, total])
    run = conduct(workflow, stop_after="study/cases")
    assert run.status == "paused"
    work = run.directory / "work/study"
    assert not (work / "total").exists()
    assert [int((work / "cases" / name / "read/count").read_text()) for name in names] == [100, 400]

    finished = resume(run.directory)
    assert finished.id == run.id and finished.status == "succeeded"
    result = (work / "total/result").read_text().strip()
    assert result == "500"
    print(result)
    ```

The script prints `500`. Resume uses the saved selection and verifies the
completed work. The two input destinations keep the counts distinct regardless
of which model finished first.
