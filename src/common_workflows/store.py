"""Local SQLite repository. A pending step state is its unique durable action."""

import fcntl
import hashlib
import json
import logging
import platform
import random
import socket
import time
from collections.abc import Generator, Mapping
from contextlib import contextmanager
from datetime import UTC, datetime
from pathlib import Path
from typing import Any
from uuid import uuid4

from alembic import command
from alembic.config import Config
from sqlalchemy import URL, Connection, create_engine, event
from sqlalchemy.exc import OperationalError
from sqlalchemy.pool import NullPool

from . import iteration, journal
from .engine import PENDING, Steps, advance
from .files import _within
from .models import Iterator, SlurmScheduler, Task, Workflow, _definition, resolve
from .specification import SpecificationMetadata
from .strategies import SearchState

type Row = dict[str, Any]
log = logging.getLogger(__name__)


def now() -> str:
    return datetime.now(UTC).isoformat(timespec="microseconds")


def digest(data: str) -> str:
    return hashlib.sha256(data.encode()).hexdigest()


def uses_slurm(steps: Steps) -> bool:
    from .iteration import expand
    from .strategies import Candidate

    root = next(iter(steps.values()))
    for address, step in steps.items():
        if isinstance(step, Task) and isinstance(step.scheduler, SlurmScheduler):
            return True
        if isinstance(step, Iterator):
            assert isinstance(root, Workflow)
            seed = Candidate(id=1, parameters={step.strategy.parameter: step.strategy.lower})
            if any(
                isinstance(s, Task) and isinstance(s.scheduler, SlurmScheduler)
                for s in expand(address, step, seed, root).values()
            ):
                return True
    return False


def snapshot(
    workflow: Workflow,
    origins: Mapping[str, str],
    steps: Steps,
    *,
    config: SpecificationMetadata | None = None,
    jobs: int = 4,
) -> str:
    requested: dict[str, int | None] = {}

    def collect(node: Task | Workflow, prefix: str, inherited: int | None) -> None:
        address = prefix + node.address_key
        if isinstance(node.scheduler, SlurmScheduler):
            inherited = node.scheduler.requested_seconds
        elif node.scheduler is not None:
            inherited = node.scheduler.wallclock
        if isinstance(node, Task):
            requested[address] = inherited
        for child in node.children:
            collect(child, address + "/", inherited)

    suites: dict[str, Any] = {}
    parameter_spaces: dict[str, Any] = {}
    workflow = _definition(workflow, suites, parameter_spaces)
    collect(workflow, "", None)
    return json.dumps(
        {
            **({"suites": suites} if suites else {}),
            **({"parameter_spaces": parameter_spaces} if parameter_spaces else {}),
            **(
                {"mediation_host": socket.gethostname(), "mediation_jobs": jobs}
                if workflow.mediation
                else {}
            ),
            "requested_seconds": requested,
            "python": platform.python_version(),
            "version": 1,
            "package": "0.1.0",
            "adapter": "slurm-1" if uses_slurm(steps) else "bash-1",
            "workflow": workflow.model_dump(mode="json"),
            "origins": origins,
            **(
                {
                    "cfg": config.cfg,
                    "config_references": config.config_references,
                    "attempt_inputs": config.attempt_inputs,
                }
                if config is not None and config.has_cfg
                else {}
            ),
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


def record(
    c: Connection,
    a: str | None,
    state: str,
    detail: str | None = None,
    *,
    previous: str | None = None,
    source: str = "runner",
    evidence: Row | None = None,
) -> None:
    seq = c.exec_driver_sql(
        "INSERT INTO events(address,state,detail,timestamp) VALUES(?,?,?,?)",
        (a, state, detail, now()),
    ).lastrowid
    if c.info.get("diagnostics"):
        c.exec_driver_sql(
            """INSERT INTO event_evidence(seq,attempt,previous,source,data)
            VALUES(?,(SELECT attempt FROM steps WHERE address=?),?,?,?)""",
            (seq, a, previous, source, json.dumps(evidence or {})),
        )
    if log.isEnabledFor(logging.INFO):
        c.info["transitions"].append((a or "run", state, previous, source))


def observe(c: Connection, row: Row, source: str, data: Row, at: str) -> None:
    """Keep freshness for each query and history only when its result changes."""
    if not c.info.get("diagnostics"):
        return
    # A slow scheduler query may finish after the task has a new attempt.
    # record() assigns events to the current attempt in this transaction.
    if step_row(c, row["address"])["attempt"] != row["attempt"]:
        return
    key = (row["attempt"], source)
    encoded = json.dumps(data, sort_keys=True)
    prior = c.exec_driver_sql(
        "SELECT data,observed_at FROM observations WHERE attempt=? AND source=?", key
    ).first()
    if prior and prior[1] > at:
        return
    success = at if data.get("availability") == "available" else None
    c.exec_driver_sql(
        """INSERT INTO observations VALUES(?,?,?,?,?)
        ON CONFLICT(attempt,source) DO UPDATE SET observed_at=excluded.observed_at,
        last_success=coalesce(excluded.last_success,observations.last_success), data=excluded.data""",
        (*key, at, success, encoded),
    )
    if not prior or prior[0] != encoded:
        record(
            c,
            row["address"],
            "observation",
            source,
            source=source,
            evidence={"observed_at": at, **data},
        )


def update(
    c: Connection,
    a: str,
    state: str,
    *,
    source: str = "runner",
    evidence: Row | None = None,
    **fields: Any,
) -> None:
    previous = c.exec_driver_sql("SELECT state FROM steps WHERE address=?", (a,)).scalar_one()
    fields["state"] = state
    sets = ", ".join(f"{k}=?" for k in fields)
    c.exec_driver_sql(f"UPDATE steps SET {sets} WHERE address=?", (*fields.values(), a))
    record(c, a, state, fields.get("detail"), previous=previous, source=source, evidence=evidence)


class Store:
    def __init__(
        self,
        directory: Path,
        *,
        create: bool = False,
        shared: Path | None = None,
        database: Path | None = None,
    ):
        self.dynamic = False
        self.directory = directory.resolve()
        self.shared = shared
        self.diagnostics = create
        self.multiple = create
        self.bound = create
        self.locator = self.directory / ".database.json"
        db = database or self.directory / "run.sqlite"
        expected_id = None
        if create:
            db.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
            # Reserve the name exclusively before SQLite or migrations can write.
            db.touch(mode=0o600, exist_ok=False)
        else:
            if self.locator.exists():
                location = json.loads(self.locator.read_text(encoding="utf-8"))
                if not (
                    isinstance(location, dict)
                    and isinstance(location.get("path"), str)
                    and Path(location["path"]).is_absolute()
                    and isinstance(location.get("id"), str)
                ):
                    raise ValueError(f"Invalid database locator at {directory}")
                db = Path(location["path"])
                expected_id = location["id"]
            if not db.is_file() or db.is_symlink():
                raise ValueError(f"No run at {directory} (missing or invalid database: {db})")
        self.database = db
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
                if expected_id is not None and row["id"] != expected_id:
                    raise ValueError("Database belongs to a different run")
                self.multiple = bool(
                    c.exec_driver_sql(
                        "SELECT 1 FROM sqlite_master WHERE type='table' AND name='attempts'"
                    ).first()
                )
                self.bound = self.multiple and any(
                    field[1] == "bound"
                    for field in c.exec_driver_sql("PRAGMA table_info(attempts)")
                )
                self.diagnostics = bool(
                    c.exec_driver_sql(
                        "SELECT 1 FROM sqlite_master WHERE type='table' AND name='event_evidence'"
                    ).first()
                )
            self.workflow, self.steps = decode(row["snapshot"], row["digest"])
            self.base_steps = self.steps
            self.dynamic = any(isinstance(step, Iterator) for step in self.steps.values())
            if self.dynamic:
                with self.engine.connect() as c:
                    c.exec_driver_sql("BEGIN")
                    self._refresh(c)
            self.shared = Path(row["shared_directory"]) if row.get("shared_directory") else None
            if uses_slurm(self.steps) != bool(self.shared):
                raise ValueError("Slurm runs require a separate shared directory")
        log.debug(
            "Opened %s run store (diagnostics=%s)",
            "new" if create else "existing",
            self.diagnostics,
        )
        self.workspace = (self.shared or self.directory) / "work"

    @contextmanager
    def claim_lock(self, key: str, *, wait: bool) -> Generator[bool]:
        """Serialize replayable work and operator recovery on this submission host.

        Lock files stay in place to preserve the inode across competing opens.
        Process exit releases the lock even if the launcher died mid-operation.
        """
        path = _within(self.directory, Path(".recovery") / key)
        path.parent.mkdir(mode=0o700, exist_ok=True)
        with path.open("a") as lock:
            try:
                fcntl.flock(lock, fcntl.LOCK_EX if wait else fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError:
                yield False
            else:
                yield True

    def check_mount(self) -> None:
        """Never create or submit work on a missing or substituted shared mount."""
        if self.shared:
            with self.read() as c:
                run_id = run_row(c)["id"]
            if (self.shared / ".run-id").read_text() != run_id:
                raise ValueError("Shared directory belongs to a different run")

    def _refresh(self, c: Connection) -> None:
        if self.dynamic and c.exec_driver_sql("SELECT count(*) FROM steps").scalar_one() > len(
            self.steps
        ):
            expanded = journal.restore(c, self.base_steps)
            if len(expanded) > len(self.steps):
                self.steps = expanded

    @contextmanager
    def read(self) -> Generator[Connection]:
        with self.engine.connect() as c:
            c.info["diagnostics"] = self.diagnostics
            c.exec_driver_sql("BEGIN")
            self._refresh(c)
            yield c

    @contextmanager
    def write(self) -> Generator[Connection]:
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
            c.info["diagnostics"] = self.diagnostics
            c.info["transitions"] = []
            self._refresh(c)
            yield c
            c.commit()
            for address, state, previous, source in c.info["transitions"]:
                log.info(
                    "%s  %s%s  [%s]", address, f"{previous} -> " if previous else "", state, source
                )

    def initialize(
        self,
        workflow: Workflow,
        steps: Steps,
        origins: Mapping[str, str],
        stop_after: str | None,
        prior: str | None,
        reused: dict[str, Row],
        *,
        config: SpecificationMetadata | None = None,
        jobs: int = 4,
    ) -> None:
        self.workflow = workflow
        self.steps = self.base_steps = steps
        self.dynamic = any(isinstance(step, Iterator) for step in steps.values())
        data = snapshot(workflow, origins, steps, config=config, jobs=jobs)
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
                journal.insert_step(c, a, i, step)
                if a in reused:
                    fields = reused[a].copy()
                    if overrides := fields.pop("overrides", None):
                        c.exec_driver_sql(
                            "UPDATE attempts SET specification=?, sources=? WHERE address=?",
                            (*overrides, a),
                        )
                    update(c, a, source="fork", **fields)
            added: Steps = {}
            for a, step in steps.items():
                if isinstance(step, Iterator) and a not in reused:
                    candidate = step.ask(SearchState())
                    body = iteration.expand(a, step, candidate, workflow)
                    journal.append(c, a, step, candidate, body)
                    added.update(body)
            self.decide(c, added=added)
        if self.database != self.directory / "run.sqlite":
            with self.locator.open("x", encoding="utf-8") as stream:
                json.dump({"path": str(self.database), "id": run_id}, stream)

    def execution(self, c: Connection) -> Steps:
        """Resolve saved retry overrides without changing the original snapshot."""
        if not self.multiple:
            return self.steps
        effective = self.steps.copy()
        for address, raw in c.exec_driver_sql(
            "SELECT address,specification FROM attempts WHERE final_row IS NULL AND specification IS NOT NULL"
        ):
            effective[address] = Task.model_validate_json(raw)
        return effective

    def decide(
        self,
        c: Connection,
        completed: str | None = None,
        *,
        cancel: bool = False,
        added: Steps | None = None,
    ) -> None:
        run = c.exec_driver_sql("SELECT status, stop_after FROM run").mappings().one()
        if run["status"] == "paused" and not cancel:
            return
        states = dict(iter(c.exec_driver_sql("SELECT address,state FROM steps")))
        if (
            completed
            and states[completed] == "failed"
            and run["status"] == "running"
            and self.multiple
        ):
            task = self.steps[completed]
            if isinstance(task, Task) and (task.retry or task.checkpoints):
                update(c, completed, "assess", source="retry")
                states[completed] = "assess"
        manual: frozenset[str] = frozenset()
        if self.multiple and "failed" in states.values():
            manual = frozenset(
                c.exec_driver_sql(
                    "SELECT address FROM attempts WHERE manual=1 AND final_row IS NULL"
                ).scalars()
            )
        result = advance(
            journal.ordered(c, self.steps | added) if added else self.steps,
            states,
            completed=completed,
            stop_after=run["stop_after"],
            cancel=cancel or run["status"] == "cancelling",
            manual=manual,
        )
        for a, state in result.states.items():
            # A failed evaluation closes its parent through policy. Staging errors
            # and cancellations can also close the parent directly in _finish.
            if (
                self.dynamic
                and (states[a] != state or a == completed)
                and state in {"failed", "cancelled", "skipped"}
                and isinstance(self.base_steps.get(a), Iterator)
            ):
                c.exec_driver_sql(
                    """UPDATE iterations SET decision=?,
                       attempt=(SELECT attempt FROM steps WHERE address=iterations.producer)
                       WHERE parent=? AND decision='pending'""",
                    (state, a),
                )
            if states[a] != state:
                cause = completed if state in {"failed", "skipped"} else None
                update(c, a, state, source="policy", evidence={"trigger": cause} if cause else None)
        if run["status"] != result.status:
            c.exec_driver_sql("UPDATE run SET status=?", (result.status,))
            record(c, None, result.status, previous=run["status"], source="policy")

    def claim(self) -> Row | None:
        with self.write() as c:
            if status(c) != "running":
                return None
            # Existing local_1 runs have only Bash steps and no backend column.
            query = "SELECT * FROM steps WHERE state IN ('ready','executable','verify')"
            if self.shared:
                query += " AND NOT (state='executable' AND backend='slurm')"
            params: tuple[float, ...] = ()
            if self.multiple:
                query = query.replace("'verify'", "'verify','assess','retry'")
                query += " AND (state!='retry' OR attempt IN (SELECT attempt FROM attempts WHERE ready_at<=?))"
                params = (time.time(),)
            row = c.exec_driver_sql(query + " ORDER BY ordinal LIMIT 1", params).mappings().first()
            if row is None:
                return None
            phase = PENDING[row["state"]]
            update(c, row["address"], phase, source="claim")
            return dict(row)
