"""Pure run-tree decisions. Only the repository may commit the returned states."""

from dataclasses import dataclass

from .models import Iterator, Task, Workflow

type Steps = dict[str, Task | Workflow]
TERMINAL = {"succeeded", "failed", "skipped", "cancelled"}
PENDING = {
    "assess": "assessing",
    "retry": "retrying",
    "ready": "staging",
    "executable": "submitting",
    "verify": "checking",
}


@dataclass(frozen=True)
class Decision:
    states: dict[str, str]
    status: str


def advance(
    steps: Steps,
    current: dict[str, str],
    *,
    completed: str | None = None,
    stop_after: str | None = None,
    cancel: bool = False,
    manual: frozenset[str] = frozenset(),
) -> Decision:
    """Propagate one committed event through the tree without performing I/O."""
    states = current.copy()
    root = next(iter(steps))
    if completed and completed == stop_after and states[completed] == "succeeded" and not cancel:
        return Decision(states, "paused")
    children: dict[str, list[str]] = {a: [] for a in steps}
    for a in steps:
        if a != root:
            children[a.rsplit("/", 1)[0]].append(a)

    def close(a: str) -> None:
        if states[a] in {"waiting", "ready", "executable"}:
            states[a] = "cancelled" if cancel else "skipped"
            for child in children[a]:
                close(child)

    def visit(a: str) -> None:
        if states[a] == "waiting":
            states[a] = "ready"
        if states[a] == "failed":
            for child in children[a]:
                close(child)
        if states[a] != "active":
            return
        group = steps[a]
        assert isinstance(group, Workflow)
        keys = children[a]
        for k in keys:
            if states[k] != "waiting":
                visit(k)
        stopped = group.failure == "stop" and any(states[k] == "failed" for k in keys)
        slots = (1 if group.mode == "serial" else group.max_parallel or len(keys)) - sum(
            states[k] not in TERMINAL | {"waiting"} for k in keys
        )
        for k in keys:
            if stopped:
                # The operator admitted this one task despite another failed
                # peer. Keep stop in force for every other unstarted child.
                if k not in manual:
                    close(k)
            elif slots > 0 and states[k] == "waiting":
                visit(k)
                slots -= 1
        if all(states[k] in TERMINAL for k in keys):
            count = sum(states[k] == "succeeded" for k in keys)
            required = {"all": len(keys), "one": 1, "none": 0}[group.success]
            states[a] = "failed" if stopped or count < required else "verify"

    if cancel:
        for a, state in current.items():
            if state not in TERMINAL | {
                "submitting",
                "submitted",
                "running",
                "staging",
                "checking",
                "assessing",
                "retrying",
            }:
                states[a] = "cancelled"
        return Decision(
            states, "cancelled" if all(s in TERMINAL for s in states.values()) else "cancelling"
        )
    visit(root)
    return Decision(states, states[root] if states[root] in TERMINAL else "running")


def boundary(steps: Steps, address: str | None) -> list[str]:
    """Ordered occurrences preceding a serial cut (including active ancestors)."""
    if address is None:
        return []
    for key, candidate in steps.items():
        if isinstance(candidate, Iterator) and address.startswith(key + "/"):
            raise ValueError(f"Select the iterator boundary {key}, not an interior evaluation")
    if address not in steps:
        raise ValueError(f"Expected a full step address, got {address!r}")
    before = list(steps)[: list(steps).index(address)]
    for a in before:
        step = steps[a]
        if address.startswith(a + "/") and isinstance(step, Workflow) and step.mode == "parallel":
            raise ValueError(f"Select the entire parallel group {a}")
    return before
