from common_workflows import Output, ParameterSpace, Parametrisation, Task, conduct

workflow = ParameterSpace(
    name="study",
    template=Task(
        name="sample",
        commands=['printf "%s %s\\n" "$CW_PARAM_MESH" "$CW_PARAM_SEED" > choice.txt'],
        outputs=[Output(path="choice.txt")],
    ),
    axes={
        "mesh": Parametrisation(values=["coarse", "fine"]),
        "seed": Parametrisation(values=[1, 2, 3]),
    },
    max_parallel=2,
)

if __name__ == "__main__":
    run = conduct(workflow)
    assert run.status == "succeeded"
    assert (run.directory / "work/study/case-4/choice.txt").read_text() == "fine 1\n"
