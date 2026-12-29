# Minimise a response with Slurm

Find the smallest value of `x²` on the interval from 0 to 4. The solver
inherits the iterator's Slurm profile. A small analysis task overrides
that profile to run on the submission host. The host also chooses the next
candidate and publishes the solution.

Save either definition as `minimum.py` or `minimum.yaml`. Both examples
require Python 3 on the compute node. The previews below submit no jobs.

=== "Python"

    ```python
    import common_workflows as cw

    solve = cw.Task(
        name="solve",
        inputs=[cw.IteratorInput(from_iterator="candidate", destination="candidate.json")],
        commands=[
            """python3 -c 'import json; x = json.load(open("candidate.json"))["parameters"]["x"]; print(x*x)' > value"""
        ],
        outputs=[cw.Output(path="value")],
    )
    analyse = cw.Task(
        name="analyse",
        scheduler=cw.BashScheduler(),
        inputs=[cw.Input(producer="solve", source="value")],
        commands=[
            """python3 -c 'import json; print(json.dumps(dict(version=1, measurements=dict(cost=float(open("value").read())))))' > metrics.json"""
        ],
        outputs=[cw.Output(path="metrics.json")],
    )
    fit = cw.Iterator(
        name="fit",
        scheduler=cw.SlurmScheduler(wallclock=300),
        body=cw.Workflow(name="simulation", tasks=[solve, analyse]),
        observation=cw.Observation(producer="analyse", source="metrics.json", measurement="cost"),
        strategy=cw.GoldenSection(parameter="x", lower=0, upper=4, atol=0.25),
        max_evaluations=12,
        final_files={"best.txt": cw.Input(producer="solve", source="value")},
    )
    workflow = cw.Workflow(name="study", tasks=[fit])
    ```

    ```sh
    common-workflows conduct --python minimum.py:workflow --dry-run --compact
    ```

=== "YAML"

    ```yaml
    tasks:
      solve:
        inputs: [{from_iterator: candidate, destination: candidate.json}]
        commands:
          - >-
            python3 -c 'import json; x = json.load(open("candidate.json"))["parameters"]["x"];
            print(x*x)' > value
        outputs: [{path: value}]
      analyse:
        scheduler: {backend: bash}
        inputs: [{producer: solve, source: value}]
        commands:
          - >-
            python3 -c 'import json;
            print(json.dumps(dict(version=1, measurements=dict(cost=float(open("value").read())))))' > metrics.json
        outputs: [{path: metrics.json}]
    workflows:
      simulation:
        tasks: [solve, analyse]
    iterators:
      fit:
        scheduler: {backend: slurm, wallclock: 300}
        body: simulation
        observation: {producer: analyse, source: metrics.json, measurement: cost}
        strategy: {method: golden_section, parameter: x, lower: 0, upper: 4, atol: 0.25}
        max_evaluations: 12
        final_files:
          best.txt: {producer: solve, source: value}
    workflow:
      name: study
      tasks: [fit]
    ```

    ```sh
    common-workflows conduct minimum.yaml --dry-run --compact
    ```

## Check the search

Expect at most 12 solver jobs and 12 local analyses before retries.
Golden-section search tests the endpoints first. It keeps narrowing the
interval until its width is at most 0.25, even though the first evaluation
already gives the minimum at `x = 0`.

For an authorised run, configure the site account and partition and follow
the [Slurm guide](../../../guides/slurm.md#advance-an-iterator). Inspect
`viz DIRECTORY --json` on the submission host. The converged row should
have `selected_evaluation` equal to 1. Look for that evaluation's value in
`work/study/fit/best.txt` under the shared directory. See
[iteration](../../../concepts/iteration.md) for the input format and recovery steps.
