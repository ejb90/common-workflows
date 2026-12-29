"""Advance one claimed local evaluation or publish a previously committed solution."""

import json

from . import iteration, journal
from .engine import Steps
from .files import _directory
from .models import MAX_STEPS, Iterator
from .store import Row, Store, rows, status, step_row, update
from .strategies import Candidate, SearchState


def assess(db: Store, row: Row, search: Iterator, steps: Steps) -> bool:
    """Return true only when the parent's normal output verification should run."""
    parent = row["address"]
    with db.read() as c:
        entry = journal.entry(c, parent)
        source = step_row(c, entry["producer"])
    if entry["decision"] == "converged":
        with db.read() as c:
            current = rows(c)
            best = journal.entry(c, parent, entry["state"]["best"]["candidate"]["id"])
        solution = {
            "version": 1,
            "parent": parent,
            "evaluation": best["evaluation"],
            "parameters": best["candidate"]["parameters"],
            "measurements": best["measurements"],
            "producer": best["producer"],
            "attempt": best["attempt"],
        }
        iteration.publish_solution(search, db.workspace, steps, current, solution)
        return True

    if entry["decision"] != "pending":
        raise ValueError("Iterator has no pending evaluation")
    previous = SearchState()
    if entry["evaluation"] > 1:
        with db.read() as c:
            previous = SearchState.model_validate(
                journal.entry(c, parent, entry["evaluation"] - 1)["state"]
            )
    candidate = Candidate.model_validate(entry["candidate"])
    producer = entry["producer"]
    sha = json.loads(source["outputs"] or "{}").get(str(search.observation.source))
    measurements = None
    state = None
    body = None
    following = None
    detail = None
    decision = "failed"
    try:
        if source["state"] != "succeeded" or not sha:
            raise ValueError(
                f"Observation producer {producer} did not succeed with verified output"
            )
        measurements = iteration.read_measurements(
            search.observation, _directory(steps[producer], db.workspace), sha
        )
        state = search.tell(previous, candidate, measurements[search.observation.measurement])
        detail = state.reason
        if state.status == "running":
            following = search.ask(state)
            body = iteration.expand(parent, search, following, db.workflow)
            decision = "continue"
        elif state.status == "converged":
            decision = "converged"
    except (OSError, ValueError) as exc:
        detail = str(exc)

    with db.write() as c:
        claim = step_row(c, parent)
        if claim["state"] != "checking" or claim["attempt"] != row["attempt"]:
            return False
        if status(c) == "cancelling":
            update(c, parent, "cancelled", source="iterator")
            c.exec_driver_sql(
                "UPDATE iterations SET decision='cancelled' WHERE parent=? AND decision='pending'",
                (parent,),
            )
            db.decide(c)
            return False
        if step_row(c, producer)["attempt"] != source["attempt"]:
            raise ValueError("Observation producer attempt changed")
        if (
            body
            and c.exec_driver_sql("SELECT count(*) FROM steps").scalar_one() + len(body) > MAX_STEPS
        ):
            decision, detail, body = (
                "failed",
                "Iterator expansion exceeds workflow size limit",
                None,
            )
        changed = c.exec_driver_sql(
            """UPDATE iterations SET decision=?,detail=?,attempt=?,sha256=?,measurements=?,state=?
               WHERE parent=? AND evaluation=? AND decision='pending'""",
            (
                decision,
                detail,
                source["attempt"],
                sha,
                json.dumps(measurements),
                state.model_dump_json() if state else None,
                parent,
                candidate.id,
            ),
        )
        if changed.rowcount != 1:
            return False
        if body:
            assert following is not None
            journal.append(c, parent, search, following, body)
        # Publication has its own recoverable verification claim. No file I/O
        # happens between committing the decision and reserving the next action.
        next_state = {"continue": "active", "failed": "failed", "converged": "verify"}[decision]
        update(
            c,
            parent,
            next_state,
            source="iterator",
            detail=detail,
            evidence={"evaluation": candidate.id, "decision": decision},
        )
        db.decide(c, parent, added=body)
    return False
