"""Durable iterator expansions. All operations here use the caller's transaction."""

import json
from typing import Any
from uuid import uuid4

from sqlalchemy import Connection

from . import iteration
from .engine import Steps
from .models import MAX_STEPS, Iterator, Task, Workflow
from .strategies import Candidate

type Entry = dict[str, Any]


def insert_step(c: Connection, address: str, ordinal: int, step: Task | Workflow) -> None:
    assert step.scheduler
    attempt = uuid4().hex
    c.exec_driver_sql(
        "INSERT INTO steps(address,ordinal,id,attempt,state,backend) VALUES(?,?,?,?,?,?)",
        (address, ordinal, uuid4().hex, attempt, "waiting", step.scheduler.backend),
    )
    if isinstance(step, Task):
        c.exec_driver_sql(
            "INSERT INTO attempts(attempt,address,number) VALUES(?,?,1)", (attempt, address)
        )


def append(c: Connection, parent: str, search: Iterator, candidate: Candidate, body: Steps) -> None:
    """Insert immediately after all previous children. Negate ordinals to avoid UNIQUE collisions."""
    size = c.exec_driver_sql("SELECT count(*) FROM steps").scalar_one()
    if size + len(body) > MAX_STEPS:
        raise ValueError(f"Iterator expansion exceeds workflow size limit {MAX_STEPS}")
    end = c.exec_driver_sql(
        "SELECT max(ordinal) FROM steps WHERE address=? OR instr(address,?)=1",
        (parent, parent + "/"),
    ).scalar_one()
    c.exec_driver_sql("UPDATE steps SET ordinal=-ordinal WHERE ordinal>?", (end,))
    c.exec_driver_sql("UPDATE steps SET ordinal=?-ordinal WHERE ordinal<0", (len(body),))
    for i, (address, step) in enumerate(body.items(), end + 1):
        insert_step(c, address, i, step)
    producer = iteration.producer_address(parent, search, candidate, search.observation.producer)
    c.exec_driver_sql(
        """INSERT INTO iterations(parent,evaluation,candidate,body,producer)
           VALUES(?,?,?,?,?)""",
        (parent, candidate.id, candidate.model_dump_json(), json.dumps(list(body)), producer),
    )


def restore(c: Connection, base: Steps) -> Steps:
    """Rebuild from the frozen template and committed candidates, never by asking again."""
    root = next(iter(base.values()))
    assert isinstance(root, Workflow)
    steps = base.copy()
    for parent, version, raw, body in c.exec_driver_sql(
        "SELECT parent,version,candidate,body FROM iterations ORDER BY parent,evaluation"
    ):
        search = base[parent]
        if version != 1 or not isinstance(search, Iterator):
            raise ValueError("Unsupported iterator journal")
        subtree = iteration.expand(parent, search, Candidate.model_validate_json(raw), root)
        if list(subtree) != json.loads(body):
            raise ValueError("Iterator expansion differs from saved addresses")
        steps.update(subtree)
    return ordered(c, steps)


def ordered(c: Connection, steps: Steps) -> Steps:
    return {
        address: steps[address]
        for address in c.exec_driver_sql("SELECT address FROM steps ORDER BY ordinal").scalars()
    }


def _decode(entry: Entry) -> Entry:
    for field in ("candidate", "body", "measurements", "state"):
        if entry[field] is not None:
            entry[field] = json.loads(entry[field])
    return entry


def _summary(row: Entry) -> str:
    """Describe the saved decision, without asking the strategy to replay it."""
    decision = row["decision"]
    if decision == "continue":
        state = row["state"]
        if interval := state["interval"]:
            parameter = state["strategy"]["parameter"]
            low, high = (
                state["history"][index - 1]["candidate"]["parameters"][parameter]
                for index in interval
            )
            return f"Continue with {parameter} in [{low}, {high}]"
        return "Continue with the upper bound"
    reason = row["detail"]
    if decision == "converged":
        criterion = "Interval tolerance" if reason == "interval_tolerance" else "Target tolerance"
        return f"Converged. {criterion} met. Selected evaluation {row['selected_evaluation']}"
    if decision == "failed":
        explanation = {
            "exhausted": "evaluation budget exhausted",
            "invalid_bracket": "endpoint measurements do not bracket the target",
            "precision_limit": "no representable candidate remains",
        }.get(reason, reason or "the body did not supply a verified observation")
        return f"Failed. {explanation}"
    return decision.capitalize()


def entries(c: Connection) -> list[Entry]:
    # Expansion reserves attempts even for tasks that will be skipped. Count
    # each task's staging claim once, including retries and staging failures.
    counts = dict(
        c.exec_driver_sql(
            """SELECT a.address, count(DISTINCT a.attempt)
           FROM attempts a JOIN event_evidence d USING(attempt) JOIN events e USING(seq)
           WHERE e.state='staging' GROUP BY a.address"""
        ).all()
    )
    result = []
    for saved in c.exec_driver_sql(
        "SELECT * FROM iterations ORDER BY parent,evaluation"
    ).mappings():
        row = _decode(dict(saved))
        row["attempt_count"] = sum(counts.get(address, 0) for address in row["body"])
        row["selected_evaluation"] = (
            row["state"]["best"]["candidate"]["id"] if row["decision"] == "converged" else None
        )
        row["summary"] = _summary(row)
        result.append(row)
    return result


def entry(c: Connection, parent: str, evaluation: int | None = None) -> Entry:
    """Read the latest decision or an explicitly selected evaluation."""
    if evaluation is None:
        row = c.exec_driver_sql(
            "SELECT * FROM iterations WHERE parent=? ORDER BY evaluation DESC LIMIT 1", (parent,)
        )
    else:
        row = c.exec_driver_sql(
            "SELECT * FROM iterations WHERE parent=? AND evaluation=?", (parent, evaluation)
        )
    return _decode(dict(row.mappings().one()))


def payload(c: Connection, address: str, steps: Steps) -> bytes:
    parent = next(
        a for a, s in steps.items() if isinstance(s, Iterator) and address.startswith(a + "/")
    )
    key = address[len(parent) + 1 :].split("/", 1)[0]
    raw = c.exec_driver_sql(
        "SELECT candidate FROM iterations WHERE parent=? AND evaluation=?",
        (parent, int(key.removeprefix("eval-"))),
    ).scalar_one()
    candidate = Candidate.model_validate_json(raw)
    return iteration.candidate_payload(candidate)
