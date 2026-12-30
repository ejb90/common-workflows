"""Read effective task definitions and outcomes from a single committed run snapshot."""

import json
from pathlib import Path

from sqlalchemy import Connection

from .models import Task
from .store import Row, Store, rows


def _workspace_owners(c: Connection) -> dict[str, str]:
    """A queued retry gets the task path only after the workspace move commits.

    The retry-to-ready transition is recorded atomically with the move's
    acknowledgement. A cancellation before that handoff keeps the old owner.
    Use saved events so inspection also works offline for existing runs.
    """
    return dict(
        c.exec_driver_sql(
            """SELECT a.address, a.previous FROM attempts a
           WHERE a.final_row IS NULL AND a.previous IS NOT NULL
           AND NOT EXISTS (
               SELECT 1 FROM event_evidence d JOIN events e USING(seq)
               WHERE d.attempt=a.attempt AND d.previous='retrying'
               AND e.state IN ('ready','cancelled')
           )"""
        ).all()
    )


def selected_rows(db: Store, c: Connection, current: dict[str, Row], attempt: str | None) -> None:
    """Annotate current rows for diagnosis, replacing just the selected historical task."""
    if not db.multiple:
        return
    owners = {a: r["attempt"] for a, r in current.items()} | _workspace_owners(c)
    for meta in c.exec_driver_sql(
        "SELECT * FROM attempts WHERE final_row IS NULL OR attempt=? ORDER BY number",
        (attempt,),
    ).mappings():
        address = meta["address"]
        if meta["final_row"] is not None:
            current[address] = json.loads(meta["final_row"])

        row = current[address]
        if row["attempt"] == meta["attempt"]:
            row["archived"] = row["attempt"] != owners[address]
            row.update(
                number=meta["number"],
                checkpoints=json.loads(meta["checkpoints"]),
                specification=meta["specification"],
            )


def _read(db: Store, step: str | None) -> dict[str, list[Row]]:
    with db.read() as c:
        current = rows(c)
        owners = _workspace_owners(c) if db.multiple else {}
        metadata: dict[str, list[Row]] = {}
        if db.multiple:
            for meta in c.exec_driver_sql(
                "SELECT * FROM attempts WHERE (? IS NULL OR address=?) ORDER BY number",
                (step, step),
            ).mappings():
                metadata.setdefault(meta["address"], []).append(dict(meta))

    history: dict[str, list[Row]] = {}
    for address, task in db.steps.items():
        if not isinstance(task, Task) or (step is not None and address != step):
            continue
        history[address] = []
        # Legacy stores have just the attempt in the steps table.
        for record in metadata.get(address, [{}]):
            raw = record.get("specification")
            effective = Task.model_validate_json(raw) if raw else task
            assert effective.path is not None
            workspace = db.workspace / effective.path
            row = current[address]
            if archived := record.get("final_row"):
                row = json.loads(archived)
            if row["attempt"] != owners.get(address, current[address]["attempt"]):
                workspace = (db.shared or db.directory) / "attempts" / row["attempt"] / "work"
            history[address].append(
                {
                    **row,
                    "number": record.get("number", 1),
                    "manual": bool(record.get("manual")),
                    "previous": record.get("previous"),
                    "ready_at": record.get("ready_at", 0),
                    "checkpoints": json.loads(record.get("checkpoints", "{}")),
                    "sources": json.loads(record.get("sources", "{}")),
                    "binding": json.loads(record.get("binding", "{}")),
                    "commands": effective.commands,
                    "specification": effective.model_dump(mode="json"),
                    "workspace": str(workspace.absolute()),
                }
            )
    return history


def all_attempts(directory: Path) -> dict[str, list[Row]]:
    """Return all task attempts in occurrence and execution order."""
    return _read(Store(directory), None)


def attempts(directory: Path, step: str) -> list[Row]:
    """Return one task's ordered attempts, including commands and local paths."""
    history = _read(Store(directory), step)
    if step not in history:
        raise ValueError(f"Expected a full task address: {step}")
    return history[step]
