"""Iterator execution through the ordinary local and Slurm dispatch paths."""

import json

import common_workflows as cw


def study():
    local = cw.BashScheduler()
    slurm = cw.SlurmScheduler(wallclock=120)
    body = cw.Workflow(
        name="simulation",
        tasks=[
            cw.Task(
                name="mesh",
                scheduler=local,
                commands=["echo 1 > scale"],
                outputs=[cw.Output(path="scale")],
            ),
            cw.Workflow(
                name="cases",
                mode="parallel",
                scheduler=slurm,
                tasks=[
                    cw.Task(
                        name=name,
                        inputs=[
                            cw.IteratorInput(
                                from_iterator="candidate", destination="candidate.json"
                            ),
                            cw.Input(producer="mesh", source="scale"),
                        ],
                        commands=[
                            "python3 -c 'import json; from pathlib import Path; "
                            'x=json.loads(Path("candidate.json").read_text())["parameters"]["x"]; '
                            'Path("value").write_text(str(x*x*int(Path("scale").read_text())))\''
                        ],
                        outputs=[cw.Output(path="value")],
                    )
                    for name in ("a", "b")
                ],
            ),
            cw.Task(
                name="analysis",
                scheduler=local,
                inputs=[cw.Input(producer="cases/a", source="value")],
                commands=[
                    "python3 -c 'import json; from pathlib import Path; "
                    'Path("metrics").write_text(json.dumps(dict(version=1, measurements=dict(y=float(Path("value").read_text())))))\''
                ],
                outputs=[cw.Output(path="metrics")],
            ),
        ],
    )
    fit = cw.Iterator(
        name="fit",
        body=body,
        strategy=cw.Bisection(parameter="x", lower=0, upper=4, target=9, atol=1e-6),
        observation=cw.Observation(producer="analysis", source="metrics", measurement="y"),
        max_evaluations=4,
        final_files={"best": cw.Input(producer="cases/a", source="value")},
    )
    return cw.Workflow(
        name="study",
        tasks=[
            fit,
            cw.Task(
                name="after",
                scheduler=local,
                inputs=[cw.Input(producer="study/fit", source="best")],
                commands=["cat best > result"],
                outputs=[cw.Output(path="result")],
            ),
        ],
    )


def test_mixed_iterator_parity(site):
    from conftest import Backend

    backend = Backend("simulated", site)
    # Force a shared workspace when the backend fixture runs the Slurm body.
    run = cw.conduct(
        study(), directory=backend.root / "db", shared_directory=backend.root / "shared"
    )
    steps = backend.settle(run.directory)
    report = cw.inspect_run(run.directory)
    rows = report["iterations"]
    assert [r["candidate"]["parameters"]["x"] for r in rows] == [0, 4, 2, 3]
    assert [r["measurements"]["y"] for r in rows] == [0, 16, 4, 9]
    assert [r["decision"] for r in rows] == ["continue"] * 3 + ["converged"]
    assert rows[-1]["selected_evaluation"] == 4
    assert all(r["attempt_count"] == 4 for r in rows)
    assert (backend.root / "shared/work/study/after/result").read_text() == "9.0"
    for row in rows:
        prefix = f"study/fit/eval-{row['evaluation']:06d}/cases"
        a, b = steps[prefix + "/a"], steps[prefix + "/b"]
        assert a["backend"] == b["backend"] == "slurm"
        assert a["batch_token"] == b["batch_token"]
        index = backend.root / "shared/batches" / a["batch_token"] / "index.json"
        assert [e["address"] for e in json.loads(index.read_text())] == [
            prefix + "/a",
            prefix + "/b",
        ]
    cw.reconcile(run.directory, apply=True)
    assert cw.inspect_run(run.directory)["iterations"] == rows


def test_slurm_retry_waits_for_accounting_and_keeps_candidate(site):
    from conftest import Backend

    body = cw.Task(
        name="solve",
        scheduler=cw.SlurmScheduler(wallclock=120),
        commands=["exit 17"],
        inputs=[cw.IteratorInput(from_iterator="candidate", destination="candidate.json")],
        outputs=[cw.Output(path="metrics")],
        retry=cw.Retry(
            max_attempts=2,
            commands=[
                'cat candidate.json; echo \'{"version":1,"measurements":{"y":0}}\' > metrics'
            ],
        ),
    )
    fit = cw.Iterator(
        name="fit",
        body=body,
        strategy=cw.Bisection(parameter="x", lower=0, upper=4, target=0, atol=1e-6),
        observation=cw.Observation(producer="solve", source="metrics", measurement="y"),
        max_evaluations=4,
    )
    run = cw.conduct(
        cw.Workflow(name="study", tasks=[fit]),
        directory=site / "db",
        shared_directory=site / "shared",
    )
    backend = Backend("simulated", site)
    report = cw.inspect_run(run.directory)
    backend._simulate(report["steps"])
    # An exit receipt without terminal scheduler evidence cannot advance the search.
    history = (site / "history").read_text()
    (site / "history").write_text("")
    cw.reconcile(run.directory, apply=True)
    assert len(cw.inspect_run(run.directory)["iterations"]) == 1
    assert not (site / "92.args").exists()
    (site / "history").write_text(history)
    cw.reconcile(run.directory, apply=True)
    backend.settle(run.directory)
    rows = cw.inspect_run(run.directory)["iterations"]
    assert len(rows) == 1 and rows[0]["decision"] == "converged"
    assert rows[0]["attempt_count"] == 2
    tries = cw.attempts(run.directory, "study/fit/eval-000001")
    assert len(tries) == 2
    assert tries[0]["attempt"] != tries[1]["attempt"]
    candidate = site / "shared/work/study/fit/eval-000001/candidate.json"
    assert json.loads(candidate.read_text())["parameters"] == {"x": 0}
    cw.reconcile(run.directory, apply=True)
    assert not (site / "93.args").exists()
