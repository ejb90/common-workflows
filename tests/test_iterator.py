"""Gate 4 phase 1 iterator decisions and file contracts (no scheduler required)."""

import hashlib
import json
import math
import re
import runpy
import shutil
import subprocess
import textwrap
from pathlib import Path

import pytest

from common_workflows import (
    Bisection,
    GoldenSection,
    Iterator,
    IteratorInput,
    Observation,
    Output,
    SearchState,
    Task,
    Workflow,
    conduct,
    load_spec,
)


def task_body() -> Task:
    return Task(
        name="analysis",
        commands=["printf '{}' > metrics.json"],
        outputs=[Output(path="metrics.json")],
    )


def iterator(strategy=None, *, max_evaluations=40, body=None) -> Iterator:
    return Iterator(
        name="fit",
        body=body or task_body(),
        observation=Observation(
            producer="analysis", source=Path("metrics.json"), measurement="response"
        ),
        strategy=strategy or Bisection(parameter="x", lower=0, upper=4, target=9, atol=1e-6),
        max_evaluations=max_evaluations,
    )


def evaluate(search: Iterator, response) -> SearchState:
    state = SearchState()
    for _ in range(search.max_evaluations):
        candidate = search.ask(state)
        assert candidate.id == len(state.history) + 1
        assert set(candidate.parameters) == {"x"}
        state = search.tell(state, candidate, response(candidate.parameters["x"]))
        assert len(state.history) == candidate.id
        if state.status != "running":
            break
    return state


def test_bisection_converges_from_both_sign_orientations():
    for response, target in ((lambda x: x * x, 9), (lambda x: -x * x, -9)):
        search = iterator(Bisection(parameter="x", lower=0, upper=4, target=target, atol=1e-6))
        state = evaluate(search, response)
        assert state.status == "converged"
        assert abs(state.best.value - target) <= 1e-6
        assert abs(state.best.candidate.parameters["x"] - 3) < 1e-4
        assert len(state.history) <= search.max_evaluations


def test_bisection_endpoint_root():
    search = iterator(Bisection(parameter="x", lower=0, upper=4, target=0, atol=1e-6))
    state = evaluate(search, lambda x: x * x)
    assert state.status == "converged"
    assert state.best.candidate.parameters["x"] == 0


def test_bisection_last_evaluation_convergence():
    search = iterator(max_evaluations=1)
    state = SearchState()
    candidate = search.ask(state)
    state = search.tell(state, candidate, 9)
    assert state.status == "converged"
    assert len(state.history) == 1
    assert state.best.candidate == candidate


def test_bisection_rejects_invalid_bracket():
    search = iterator(Bisection(parameter="x", lower=0, upper=4, target=20, atol=1e-6))
    state = evaluate(search, lambda x: x * x)
    assert state.status == "failed"
    assert state.reason
    assert len(state.history) <= search.max_evaluations


def test_bisection_exhaustion_is_distinct_from_convergence():
    search = iterator(max_evaluations=2)
    state = evaluate(search, lambda x: x * x)
    assert state.status == "failed"
    assert state.reason == "exhausted"
    assert len(state.history) == 2


def test_tell_rejects_wrong_candidate_and_nonfinite_measurement():
    search = iterator()
    state = SearchState()
    candidate = search.ask(state)
    with pytest.raises(ValueError):
        search.tell(state, candidate.model_copy(update={"id": 2}), 1)
    with pytest.raises(ValueError):
        search.tell(state, candidate, float("nan"))
    with pytest.raises(ValueError):
        search.tell(state, candidate, True)
    assert state.history == ()


def test_golden_section_minimises_bounded_scalar():
    search = iterator(GoldenSection(parameter="x", lower=0, upper=4, atol=1e-4), max_evaluations=40)
    state = evaluate(search, lambda x: (x - 1.5) ** 2)
    assert state.status == "converged"
    assert abs(state.best.candidate.parameters["x"] - 1.5) < 1e-3
    assert state.best.value < 1e-5


def test_golden_section_ties_are_reproducible():
    search = iterator(GoldenSection(parameter="x", lower=0, upper=4, atol=1e-4))
    first = evaluate(search, lambda _x: 1)
    second = evaluate(search, lambda _x: 1)
    assert first == second
    assert first.status == "converged"
    assert first.best == first.history[0]


@pytest.mark.parametrize("minimum", [0, 4])
def test_golden_section_can_select_a_boundary(minimum):
    search = iterator(GoldenSection(parameter="x", lower=0, upper=4, atol=1e-4))
    state = evaluate(search, lambda x: (x - minimum) ** 2)
    assert state.status == "converged"
    assert state.best.candidate.parameters["x"] == minimum
    assert state.best.value == 0


@pytest.mark.parametrize("strategy", ["bisection", "golden_section"])
def test_adjacent_floats_finish_with_precision_reason(strategy):
    lower, upper = 1.0, math.nextafter(1.0, math.inf)
    if strategy == "bisection":
        method = Bisection(parameter="x", lower=lower, upper=upper, target=0, atol=1e-20)
    else:
        method = GoldenSection(parameter="x", lower=lower, upper=upper, atol=1e-20)

    def response(x):
        return -1 if strategy == "bisection" and x == lower else 1

    state = evaluate(iterator(method), response)
    assert state.status == "failed"
    assert state.reason == "precision_limit"
    assert len(state.history) == 2


@pytest.mark.parametrize("limit", [0, -1, True])
def test_evaluation_limit_must_be_positive_integer(limit):
    with pytest.raises(ValueError):
        iterator(max_evaluations=limit)


def test_observation_reads_recorded_hash_and_named_measurement(tmp_path: Path):
    search = iterator()
    payload = b'{"version":1,"measurements":{"response":3.25}}'
    (tmp_path / "metrics.json").write_bytes(payload)
    digest = hashlib.sha256(payload).hexdigest()
    assert search.read_observation(tmp_path, digest) == 3.25
    with pytest.raises(ValueError):
        search.read_observation(tmp_path, "0" * 64)


@pytest.mark.parametrize(
    "payload",
    [
        b'{"version":1,"measurements":{"other":3}}',
        b'{"version":1,"measurements":{"response":true}}',
        b'{"version":1,"measurements":{"response":NaN}}',
        b'{"version":1,"measurements":{"response":Infinity}}',
        b'{"version":1,"measurements":{"response":1,"response":2}}',
        b'{"version":1,"measurements":{"response":1},"version":1}',
        b'{"version":1,"measurements":{"response":3},"extra":1}',
        b'{"version":2,"measurements":{"response":3}}',
        b'{"version":1,"measurements":{"response":"3"}}',
        b"\xff",
        b"not json",
    ],
)
def test_observation_rejects_invalid_json_contract(tmp_path: Path, payload: bytes):
    search = iterator()
    (tmp_path / "metrics.json").write_bytes(payload)
    with pytest.raises(ValueError):
        search.read_observation(tmp_path, hashlib.sha256(payload).hexdigest())


def test_generated_candidate_is_private_and_versioned(tmp_path: Path):
    solver = Task(
        name="solve",
        inputs=[IteratorInput(from_iterator="candidate", destination=Path("candidate.json"))],
        commands=["cat candidate.json > result"],
        outputs=[Output(path="result")],
    )
    body = Workflow(name="simulation", tasks=[solver, task_body()])
    search = iterator(body=body)
    candidate = search.ask(SearchState())
    first, second = tmp_path / "first", tmp_path / "second"
    first.mkdir()
    second.mkdir()
    search.stage_candidate(candidate, first, solver)
    search.stage_candidate(candidate, second, solver)
    payload = json.loads((first / "candidate.json").read_text())
    assert payload == {"version": 1, "parameters": candidate.parameters}
    (first / "candidate.json").write_text("changed")
    assert json.loads((second / "candidate.json").read_text()) == payload
    with pytest.raises(FileExistsError):
        search.stage_candidate(candidate, second, solver)
    with pytest.raises(ValueError):
        search.stage_candidate(
            candidate.model_copy(update={"parameters": {"other": 1}}), tmp_path, solver
        )


def test_observation_rejects_oversized_file(tmp_path: Path):
    search = iterator()
    payload = b" " * (1024 * 1024 + 1)
    (tmp_path / "metrics.json").write_bytes(payload)
    with pytest.raises(ValueError):
        search.read_observation(tmp_path, hashlib.sha256(payload).hexdigest())


def test_nested_body_uses_relative_producer_address():
    nested = Workflow(name="post", tasks=[task_body()])
    body = Workflow(name="simulation", tasks=[Task(name="solve", commands=["true"]), nested])
    search = Iterator(
        name="fit",
        body=body,
        observation=Observation(
            producer="post/analysis", source=Path("metrics.json"), measurement="response"
        ),
        strategy=Bisection(parameter="x", lower=0, upper=4, target=9, atol=1e-6),
        max_evaluations=30,
    )
    assert search.observation.producer == "post/analysis"
    with pytest.raises(ValueError, match="observation"):
        iterator(body=body)


def test_rejects_undeclared_observation_file():
    with pytest.raises(ValueError, match="observation"):
        iterator(body=Task(name="analysis", commands=["true"]))


def test_rejects_nested_iterator():
    with pytest.raises(ValueError, match=r"[Nn]ested"):
        iterator(body=Workflow(name="simulation", tasks=[iterator()]))


def test_yaml_and_python_definitions_match(tmp_path: Path):
    spec = tmp_path / "iterator.yaml"
    spec.write_text(
        """\
tasks:
  analysis:
    commands: ["printf '{}' > metrics.json"]
    outputs: [{path: metrics.json}]
workflows:
  simulation: {tasks: [analysis]}
iterators:
  fit:
    body: simulation
    observation: {producer: analysis, source: metrics.json, measurement: response}
    strategy: {method: bisection, parameter: x, lower: 0, upper: 4, target: 9, atol: 0.000001}
    max_evaluations: 40
workflow: {name: study, tasks: [fit]}
""",
        encoding="utf-8",
    )
    actual, _ = load_spec(spec)
    expected = Workflow(
        name="study", tasks=[iterator(body=Workflow(name="simulation", tasks=[task_body()]))]
    )
    assert actual == expected

    # Reusable definitions can be left unselected by a workflow layer.
    spec.write_text(spec.read_text().replace("tasks: [fit]", "tasks: [analysis]"))
    ordinary, _ = load_spec(spec)
    assert ordinary.tasks == [task_body()]


def test_documented_python_and_yaml_examples_match(tmp_path: Path):
    page = Path(__file__).resolve().parents[1] / "docs/concepts/iteration.md"
    text = page.read_text(encoding="utf-8")
    python_tab, yaml_tab = text.split('=== "YAML"', 1)
    [python] = re.findall(r"^    ```python\n(.*?)^    ```$", python_tab, re.MULTILINE | re.DOTALL)
    [yaml] = re.findall(r"^    ```yaml\n(.*?)^    ```$", yaml_tab, re.MULTILINE | re.DOTALL)
    script = tmp_path / "example.py"
    spec = tmp_path / "example.yaml"
    script.write_text(textwrap.dedent(python), encoding="utf-8")
    spec.write_text(textwrap.dedent(yaml), encoding="utf-8")
    expected = runpy.run_path(str(script))["workflow"]
    actual, _ = load_spec(spec)
    assert actual == expected
    bundled, _ = load_spec(page.parents[2] / "examples/iterator.yaml")
    assert bundled == actual
    from_python, _ = load_spec(python=f"{script}:workflow")
    assert from_python == actual

    search = expected.tasks[0]
    assert isinstance(search, Iterator)
    assert isinstance(search.body, Workflow)
    state = SearchState()
    values = []
    while state.status == "running":
        candidate = search.ask(state)
        values.append(candidate.parameters["x"])
        workspaces = {}
        for step in search.body.tasks:
            workspace = tmp_path / f"evaluation-{candidate.id}" / step.name
            workspace.mkdir(parents=True)
            workspaces[step.name] = workspace
            for input_ in step.inputs:
                if isinstance(input_, IteratorInput):
                    search.stage_candidate(candidate, workspace, step)
                else:
                    source = workspaces[input_.producer] / input_.source
                    shutil.copy2(source, workspace / input_.destination)
            for command in step.commands:
                subprocess.run(["bash", "-c", command], cwd=workspace, check=True, timeout=10)
            for output in step.outputs:
                assert (workspace / output.path).is_file()
        observation = workspaces[search.observation.producer] / search.observation.source
        recorded_hash = hashlib.sha256(observation.read_bytes()).hexdigest()
        measurement = search.read_observation(observation.parent, recorded_hash)
        state = search.tell(state, candidate, measurement)

    assert values == [0, 4, 2, 3]
    assert state.status == "converged"
    assert state.best.candidate.parameters["x"] == 3
    assert state.best.value == 9


def test_replay_keeps_strategy_and_isolates_the_original_candidate():
    search = iterator(max_evaluations=4)
    state = SearchState()
    for x in (0, 4, 2, 3):
        candidate = search.ask(state)
        assert candidate.parameters == {"x": x}
        state = search.tell(state, candidate, x * x)
        candidate.parameters["x"] = 123
        state = SearchState.model_validate_json(state.model_dump_json())
        assert state.history[-1].candidate.parameters == {"x": x}
        if state.status == "running":
            with pytest.raises(ValueError, match="strategy"):
                iterator(GoldenSection(parameter="x", lower=0, upper=4, atol=0.01)).ask(state)
    assert state.status == "converged"
    assert state.best.value == 9


def test_generated_input_requires_iterator_and_disjoint_destination(tmp_path):
    generated = IteratorInput(from_iterator="candidate", destination=Path("candidate.json"))
    with pytest.raises(ValueError):
        Task(
            name="code",
            commands=["true"],
            inputs=[generated],
            outputs=[Output(path="candidate.json")],
        )
    task = Task(name="code", commands=["true"], inputs=[generated])
    with pytest.raises(ValueError, match="iterator body"):
        conduct(Workflow(name="study", tasks=[task]), directory=tmp_path / "run")
    assert not (tmp_path / "run").exists()
