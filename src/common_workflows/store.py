"""Local SQLite repository. A pending step state is its unique durable action."""

import hashlib
import json
import random
import time
from collections.abc import Iterator, Mapping
from contextlib import contextmanager
from pathlib import Path
from typing import Any
from uuid import uuid4

from alembic import command
from alembic.config import Config
from sqlalchemy import URL, Connection, create_engine, event
from sqlalchemy.exc import OperationalError
from sqlalchemy.pool import NullPool

from .engine import PENDING, Steps, advance
from .models import SlurmScheduler, Task, Workflow, resolve

type Row = dict[str, Any]


def digest(data: str) -> str:
    return hashlib.sha256(data.encode()).hexdigest()


def uses_slurm(steps: Steps) -> bool:
    return any(
        isinstance(s, Task) and isinstance(s.scheduler, SlurmScheduler) for s in steps.values()
    )


def snapshot(workflow: Workflow, origins: Mapping[str, str], steps: Steps) -> str:
    return json.dumps(
        {
            "version": 1,
            "package": "0.1.0",
            "adapter": "slurm-1" if uses_slurm(steps) else "bash-1",
            "workflow": workflow.model_dump(mode="json"),
            "origins": origins,
            "resolved": next(iter(steps.values())).model_dump(mode="json"),
        },
        sort_keys=True,
    )


def decode(data: str, checksum: str) -> tuple[Workflow, Steps]:
    if digest(data) != checksum:
        raise ValueError("Snapshot checksum mismatch")
    fields = json.loads(data)
    if (fields["version"], fields["package"]) != (1, "0.1.0") or fields["adapter"] not in {
        "bash-1",
        "slurm-1",
    }:
        raise ValueError("Incompatible workflow snapshot")
    workflow = Workflow.model_validate(fields["workflow"])
    steps = resolve(workflow)
    if next(iter(steps.values())).model_dump(mode="json") != fields.get("resolved"):
        raise ValueError("Resolved workflow differs from the run snapshot")
    return workflow, steps


def run_row(c: Connection) -> Row:
    return dict(c.exec_driver_sql("SELECT * FROM run").mappings().one())


def status(c: Connection) -> str:
    return str(c.exec_driver_sql("SELECT status FROM run").scalar_one())


def step_row(c: Connection, address: str) -> Row:
    return dict(
        c.exec_driver_sql("SELECT * FROM steps WHERE address=?", (address,)).mappings().one()
    )


def rows(c: Connection) -> dict[str, Row]:
    return {
        r["address"]: dict(r)
        for r in c.exec_driver_sql("SELECT * FROM steps ORDER BY ordinal").mappings()
    }


def record(c: Connection, a: str | None, state: str, detail: str | None = None) -> None:
    c.exec_driver_sql("INSERT INTO events(address,state,detail) VALUES(?,?,?)", (a, state, detail))


def update(c: Connection, a: str, state: str, **fields: Any) -> None:
    fields["state"] = state
    sets = ", ".join(f"{k}=?" for k in fields)
    c.exec_driver_sql(f"UPDATE steps SET {sets} WHERE address=?", (*fields.values(), a))
    record(c, a, state, fields.get("detail"))


class Store:
    def __init__(self, directory: Path, *, create: bool = False, shared: Path | None = None):
        self.directory = directory.resolve()
        self.shared = shared
        db = self.directory / "run.sqlite"
        if not create and not db.is_file():
            raise ValueError(f"No run at {directory}")
        self.engine = create_engine(
            URL.create("sqlite", database=str(db)), poolclass=NullPool, connect_args={"timeout": 2}
        )

        @event.listens_for(self.engine, "connect")
        def configure(conn: Any, _: Any) -> None:
            conn.execute("PRAGMA synchronous=FULL")

        if create:
            with self.engine.begin() as c:
                c.exec_driver_sql("PRAGMA journal_mode=WAL")
                cfg = Config()
                cfg.set_main_option(
                    "script_location", str(Path(__file__).parent / "migrations").replace("%", "%%")
                )
                cfg.attributes["connection"] = c
                command.upgrade(cfg, "head")
        else:
            with self.read() as c:
                row = run_row(c)
            self.workflow, self.steps = decode(row["snapshot"], row["digest"])
            self.shared = Path(row["shared_directory"]) if row.get("shared_directory") else None
            if uses_slurm(self.steps) != bool(self.shared):
                raise ValueError("Slurm runs require a separate shared directory")
        self.workspace = (self.shared or self.directory) / "work"

    def check_mount(self) -> None:
        """Never create or submit work on a missing or substituted shared mount."""
        if self.shared:
            with self.read() as c:
                run_id = run_row(c)["id"]
            if (self.shared / ".run-id").read_text() != run_id:
                raise ValueError("Shared directory belongs to a different run")

    @contextmanager
    def read(self) -> Iterator[Connection]:
        with self.engine.connect() as c:
            c.exec_driver_sql("BEGIN")
            yield c

    @contextmanager
    def write(self) -> Iterator[Connection]:
        with self.engine.connect() as c:
            for n in range(4):
                try:
                    c.exec_driver_sql("BEGIN IMMEDIATE")
                    break
                except OperationalError as exc:
                    c.rollback()
                    if n == 3 or "locked" not in str(exc):
                        raise
                    time.sleep(random.uniform(0.01, 0.1) * (n + 1))
            yield c
            c.commit()

    def initialize(
        self,
        workflow: Workflow,
        steps: Steps,
        origins: Mapping[str, str],
        stop_after: str | None,
        prior: str | None,
        reused: dict[str, Row],
    ) -> None:
        self.workflow = workflow
        self.steps = steps
        data = snapshot(workflow, origins, steps)
        run_id = uuid4().hex
        if self.shared:
            (self.shared / ".run-id").write_text(run_id)
        with self.write() as c:
            c.exec_driver_sql(
                "INSERT INTO run VALUES(?,?,?,?,?,?,?)",
                (
                    run_id,
                    "running",
                    data,
                    digest(data),
                    stop_after,
                    prior,
                    str(self.shared) if self.shared else None,
                ),
            )
            for i, (a, step) in enumerate(steps.items()):
                assert step.scheduler
                c.exec_driver_sql(
                    "INSERT INTO steps(address,ordinal,id,attempt,state,backend) VALUES(?,?,?,?,?,?)",
                    (a, i, uuid4().hex, uuid4().hex, "waiting", step.scheduler.backend),
                )
                if a in reused:
                    update(c, a, **reused[a])
            self.decide(c)

    def decide(self, c: Connection, completed: str | None = None, *, cancel: bool = False) -> None:
        run = c.exec_driver_sql("SELECT status, stop_after FROM run").mappings().one()
        if run["status"] == "paused" and not cancel:
            return
        states = {a: s for a, s in c.exec_driver_sql("SELECT address,state FROM steps")}
        result = advance(
            self.steps,
            states,
            completed=completed,
            stop_after=run["stop_after"],
            cancel=cancel or run["status"] == "cancelling",
        )
        for a, state in result.states.items():
            if states[a] != state:
                update(c, a, state)
        if run["status"] != result.status:
            c.exec_driver_sql("UPDATE run SET status=?", (result.status,))
            record(c, None, result.status)

    def claim(self) -> Row | None:
        with self.write() as c:
            if status(c) != "running":
                return None
            # Existing local_1 runs have only Bash steps and no backend column.
            query = "SELECT * FROM steps WHERE state IN ('ready','executable','verify')"
            if self.shared:
                query += " AND NOT (state='executable' AND backend='slurm')"
            row = c.exec_driver_sql(query + " ORDER BY ordinal LIMIT 1").mappings().first()
            if row is None:
                return None
            phase = PENDING[row["state"]]
            update(c, row["address"], phase)
            return dict(row)
