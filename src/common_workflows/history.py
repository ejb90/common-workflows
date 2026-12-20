"""Read effective task definitions and outcomes from a single committed run snapshot."""

import json
from pathlib import Path

from sqlalchemy import Connection

from .models import Task
from .store import Row, Store, rows


def selected_rows(db: Store, c: Connection, current: dict[str, Row], attempt: str | None) -> None:
    """Annotate current rows for diagnosis, replacing just the selected historical task."""
    if not db.multiple:
        return
    for meta in c.exec_driver_sql(
        "SELECT * FROM attempts WHERE final_row IS NULL OR attempt=? ORDER BY number",
        (attempt,),
    ).mappings():
        address = meta["address"]
        if meta["final_row"] is not None:
            current[address] = json.loads(meta["final_row"])
            current[address]["archived"] = True
        row = current[address]
        if row["attempt"] == meta["attempt"]:
            row.update(
                number=meta["number"],
                checkpoints=json.loads(meta["checkpoints"]),
                specification=meta["specification"],
            )


def _read(db: Store, step: str | None) -> dict[str, list[Row]]:
    with db.read() as c:
        current = rows(c)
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
