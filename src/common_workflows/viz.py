"""Display options and Rich views of a saved run."""

import os
import tomllib
from collections.abc import Mapping
from dataclasses import dataclass
from pathlib import Path

from rich.table import Table
from rich.text import Text
from rich.tree import Tree

from .store import Row
from .viz_filter import COLUMNS, Predicate, compile_filter

type Cells = Mapping[str, str | None]
_DEFAULT_TABLE = ("address", "state", "exit", "attempt", "job_id", "detail")
_HEADINGS = {"job_id": "Slurm job", "scheduler_state": "Scheduler state"}
_STATE_STYLES = {
    "succeeded": "green",
    "running": "cyan",
    "paused": "yellow",
    "pending": "yellow",
    "failed": "bold red",
    "skipped": "yellow",
    "cancelled": "magenta",
}


def _state_text(value: str, state: str | None) -> Text:
    result = Text(value)
    if state in _STATE_STYLES and state is not None:
        start = value.find(state)
        if start >= 0:
            result.stylize(_STATE_STYLES[state], start, start + len(state))
    return result


@dataclass(frozen=True)
class View:
    columns: tuple[str, ...] | None
    predicate: Predicate | None


def load_view(columns: str | None, expression: str | None, config: Path | None) -> View:
    """Resolve each option independently, preferring CLI over environment over TOML."""
    settings = {}
    if config is not None:
        with config.open("rb") as stream:
            section = tomllib.load(stream).get("viz")
        if not isinstance(section, dict):
            raise ValueError(f"{config} requires a [viz] table")
        if unknown := section.keys() - {"columns", "filter"}:
            raise ValueError(f"Unknown [viz] settings: {', '.join(sorted(map(str, unknown)))}")
        settings = section

    if columns is None:
        columns = os.getenv("COMMON_WORKFLOWS_VIZ_COLUMNS")
    selected = columns.split(",") if columns is not None else settings.get("columns")
    order = None
    if selected is not None:
        if not isinstance(selected, list) or not all(isinstance(c, str) for c in selected):
            raise ValueError("[viz] columns must be an array of strings")
        order = tuple(c.strip() for c in selected)
        if not order or "" in order:
            raise ValueError("Column names cannot be empty")
        for name in order:
            if name not in COLUMNS:
                raise ValueError(f"Unknown column {name!r}. Choose from {', '.join(COLUMNS)}")
            if order.count(name) > 1:
                raise ValueError(f"Duplicate column {name!r}")

    if expression is None:
        expression = os.getenv("COMMON_WORKFLOWS_VIZ_FILTER", settings.get("filter"))
    if expression is not None and not isinstance(expression, str):
        raise ValueError("[viz] filter must be a string")
    return View(order, compile_filter(expression) if expression is not None else None)


def _cells(address: str, row: Row) -> Cells:
    return {
        "address": address,
        "name": address.rpartition("/")[2],
        "state": row["state"],
        "exit": str(row["exit_code"]) if row["exit_code"] is not None else None,
        "attempt": row["attempt"],
        "job_id": row.get("job_id") or None,
        "scheduler_state": row.get("scheduler_state") or None,
        "detail": row["detail"] or ("reused" if row["reused"] else None),
    }


def _default_label(name: str, row: Row) -> str:
    label = f"{name}  {row['state']}  {row['attempt']}  {row['detail'] or ''}"
    if row.get("job_id"):
        label += f"  Slurm {row['job_id']} {row['scheduler_state']}"
    return label


def render_steps(
    data: Row,
    view: View,
    as_table: bool,
    history: dict[str, list[Row]] | None = None,
) -> Table | Tree:
    rows = {address: _cells(address, row) for address, row in data["steps"].items()}
    matches = {
        address
        for address, cells in rows.items()
        if view.predicate is None or view.predicate(cells)
    }
    selected: dict[str, list[tuple[Row, Cells]]] = {}
    for address, attempts in (history or {}).items():
        for attempt in attempts:
            values = _cells(address, attempt)
            if view.predicate is None or view.predicate(values):
                selected.setdefault(address, []).append((attempt, values))
    if as_table:
        columns = view.columns or _DEFAULT_TABLE
        headers = [_HEADINGS.get(c, c.capitalize()) for c in columns]
        if history is not None:
            headers.insert(0, "#")
        table = Table(*headers, title=f"Run {data['status']}")
        entries: list[tuple[Row, Cells]]
        for address, values in rows.items():
            if history is None:
                entries = [({}, values)] if address in matches else []
            else:
                entries = selected.get(address, [])
            for entry, cells in entries:
                fields = [
                    _state_text(
                        cells[c] or ("" if c == "detail" and not view.columns else "—"),
                        cells["state"] if c == "state" else None,
                    )
                    for c in columns
                ]
                if history is not None:
                    fields.insert(0, Text(str(entry["number"])))
                table.add_row(*fields)
        return table

    visible = matches.union(selected)
    for address in visible.copy():
        parent = address.rpartition("/")[0]
        while parent and parent not in visible:
            visible.add(parent)
            parent = parent.rpartition("/")[0]
    root = Tree(_state_text(f"{data['id']}  {data['status']}", data["status"]))
    nodes = {"": root}
    for address, cells in rows.items():
        if address not in visible:
            continue
        parent, _, name = address.rpartition("/")
        if view.columns:
            label = "  ".join(cells[c] or "—" for c in view.columns)
            if address not in matches and not {"name", "address"}.intersection(view.columns):
                label = f"{name}  {label}"
        else:
            label = _default_label(name, data["steps"][address])
        if address not in matches:
            label = f"[context] {label}"
        nodes[address] = nodes[parent].add(_state_text(label, cells["state"]))
        for attempt, values in selected.get(address, []):
            number = f"#{attempt['number']}"
            if view.columns:
                detail = number + "  " + "  ".join(values[c] or "—" for c in view.columns)
            else:
                detail = _default_label(number, attempt)
            nodes[address].add(_state_text(detail, values["state"]))
    return root
