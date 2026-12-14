import itertools

import pytest
from hypothesis import given
from hypothesis import strategies as st

from common_workflows.engine import advance
from common_workflows.models import Task, Workflow, resolve


@pytest.mark.parametrize(
    "mode,success,failure",
    list(itertools.product(["serial", "parallel"], ["one", "all", "none"], ["continue", "stop"])),
)
@pytest.mark.parametrize("second", ["failed", "succeeded"])
def test_policy(mode, success, failure, second):
    steps = resolve(
        Workflow(
            name="w",
            tasks=[Task(name=x, commands=["true"]) for x in "ab"],
            mode=mode,
            success=success,
            failure=failure,
        )
    )
    states = {"w": "active", "w/a": "failed", "w/b": "waiting"}
    decision = advance(steps, states)
    assert states["w/b"] == "waiting"
    if failure == "stop":
        assert decision.states["w/b"] == "skipped"
        assert decision.status == "failed"
    else:
        assert decision.states["w/b"] == "ready"
        states["w/b"] = second
        ok = success == "none" or (success == "one" and second == "succeeded")
        assert advance(steps, states).states["w"] == ("verify" if ok else "failed")


@given(st.permutations(list("abcd")))
def test_join(order):
    tasks = [Task(name=x, commands=["true"]) for x in "abcd"]
    steps = resolve(
        Workflow(name="r", tasks=[Workflow(name="p", mode="parallel", tasks=tasks), tasks[0]])
    )
    states = dict.fromkeys(steps, "waiting")
    states.update({"r": "active", "r/p": "active"})
    for i, key in enumerate(order):
        states[f"r/p/{key}"] = "succeeded"
        states = advance(steps, states).states
        assert states["r/a"] == "waiting"
        assert states["r/p"] == ("verify" if i == 3 else "active")
        assert advance(steps, states).states == states
    states["r/p"] = "succeeded"
    assert advance(steps, states).states["r/a"] == "ready"


def test_parallel_limit_and_stop_drain():
    steps = resolve(
        Workflow(
            name="r",
            mode="parallel",
            max_parallel=2,
            tasks=[Task(name=x, commands=["true"]) for x in "abcd"],
        )
    )
    states = dict.fromkeys(steps, "waiting")
    states["r"] = "active"
    states = advance(steps, states).states
    assert list(states.values()) == ["active", "ready", "ready", "waiting", "waiting"]
    states.update({"r/a": "succeeded", "r/b": "running"})
    states = advance(steps, states).states
    assert states["r/c"] == "ready" and states["r/d"] == "waiting"
    states.update({"r/b": "failed", "r/c": "running"})
    pending = advance(steps, states)
    assert pending.status == "running" and pending.states["r/d"] == "skipped"
    finished = {**pending.states, "r/c": "succeeded"}
    assert advance(steps, finished).status == "failed"
