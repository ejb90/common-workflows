"""Read one committed snapshot. Enrichment and file export are explicit operations."""

import json
import logging
import os
import shlex
import shutil
import tempfile
from collections import Counter, defaultdict
from pathlib import Path
from typing import Literal
from uuid import uuid4

from pydantic import BaseModel, Field, PrivateAttr

from . import accounting, batch
from .engine import TERMINAL
from .history import selected_rows
from .models import Task, Workflow
from .store import Row, Store, digest, now, rows, run_row

log = logging.getLogger(__name__)


class DiagnosticEvent(BaseModel):
    schema_version: Literal[1] = 1
    run_id: str
    seq: int
    timestamp: str
    address: str | None
    attempt_id: str | None
    previous: str | None
    state: str
    source: str
    evidence: Row


class FileCheck(BaseModel):
    path: str
    status: Literal["passed", "failed", "not_checked", "unknown"]
    kind: str | None = None
    size_bytes: int | None = None
    mtime_ns: int | None = None
    sha256: str | None = None
    expected_kind: str | None = None
    minimum_bytes: int | None = None
    maximum_bytes: int | None = None
    exact_bytes: int | None = None
    fresh_since_ns: int | None = None
    mtime_operator: str | None = None
    expected_mtime_ns: int | None = None
    requires_text: bool = False
    text_rule: Literal["all", "any"] | None = None
    text_count: int | None = None
    matched_text_indices: list[int] | None = None
    tail_bytes: int | None = None
    search_from_end: bool | None = None
    mode: str | None = None
    producer: str | None = None
    producer_attempt: str | None = None
    reason: str | None = None


class StepDiagnostic(BaseModel):
    address: str
    occurrence_id: str
    attempt_id: str
    attempt_number: int = 1
    checkpoints: dict[str, Row] = Field(default_factory=dict)
    kind: Literal["task", "workflow"]
    backend: str
    state: str
    phase: str | None = None
    reason: str | None = None
    caused_by: list[str] = Field(default_factory=list)
    inferred: bool = False
    tolerated: bool = False
    policy: Row | None = None
    reused: bool
    prior_attempt: str | None = None
    archives: dict[str, str] = Field(default_factory=dict)
    result_id: str | None = None
    parent_result_id: str | None = None
    exit_code: int | None
    signal: int | None = None
    wrapper_returncode: int | None = None
    receipt: str | None = None
    job_id: str | None = None
    cluster: str | None = None
    batch_token: str | None = None
    array_index: int | None = None
    scheduler_state: str | None = None
    observations: dict[str, Row] = Field(default_factory=dict)
    requested_wallclock_seconds: int | None = None
    request: Row
    timestamps: dict[str, str] = Field(default_factory=dict)
    durations_seconds: dict[str, float] = Field(default_factory=dict)
    inputs: list[FileCheck] = Field(default_factory=list)
    outputs: list[FileCheck] = Field(default_factory=list)
    paths: dict[str, str] = Field(default_factory=dict)
    payload_sha256: str | None = None
    _detail: str | None = PrivateAttr(default=None)


class DiagnosticReport(BaseModel):
    """Portable fields exclude absolute roots, raw errors, commands and log text."""

    schema_version: Literal[1] = 1
    run_id: str
    prior_run_id: str | None
    status: str
    generated_at: str
    through_event: int
    workflow_sha256: str
    package_version: str
    adapter: str
    python_version: str | None = None
    specification_files: list[str] = Field(default_factory=list)
    counts: dict[str, int]
    steps: list[StepDiagnostic]
    events: list[DiagnosticEvent]
    _roots: dict[str, Path] = PrivateAttr(default_factory=dict)

    def path(self, relative: str) -> Path:
        root, _, name = relative.partition("/")
        return self._roots[root] / name


def _portable_checkpoints(checks: Row) -> dict[str, Row]:
    # Raw exception text may include absolute paths and text verification rules.
    return {
        name: {key: value for key, value in check.items() if key != "detail"}
        for name, check in checks.items()
    }


def _events(
    db: Store,
    selected: str | None,
) -> tuple[Row, dict[str, Row], list[DiagnosticEvent], dict[str, dict[str, Row]]]:
    observations: dict[str, dict[str, Row]] = defaultdict(dict)
    with db.read() as c:
        run = run_row(c)
        current = rows(c)
        selected_rows(db, c, current, selected)
        query = "SELECT * FROM events ORDER BY seq"
        if db.diagnostics:
            query = """SELECT e.*,d.previous,d.source,d.attempt,d.data
                FROM events e LEFT JOIN event_evidence d USING(seq) ORDER BY seq"""
            for attempt, source, at, last, data in c.exec_driver_sql("SELECT * FROM observations"):
                observations[attempt][source] = {
                    **json.loads(data),
                    "observed_at": at,
                    "last_success": last,
                }
        events = []
        for event in c.exec_driver_sql(query).mappings():
            timestamp = event["timestamp"]
            if " " in timestamp:
                timestamp = timestamp.replace(" ", "T") + "Z"
            evidence = json.loads(event.get("data") or "{}")
            if "checkpoints" in evidence:
                evidence["checkpoints"] = _portable_checkpoints(evidence["checkpoints"])
            events.append(
                DiagnosticEvent(
                    run_id=run["id"],
                    seq=event["seq"],
                    timestamp=timestamp,
                    address=event["address"],
                    attempt_id=event.get("attempt"),
                    previous=event.get("previous"),
                    state=event["state"],
                    source=event.get("source") or "legacy",
                    evidence=evidence,
                )
            )
    return run, current, events, observations


def _paths(step: Task | Workflow, d: StepDiagnostic, shared: bool) -> dict[str, str]:
    work_root = "shared" if shared else "local"
    paths = {"workspace": f"{work_root}/work/{step.path}"}
    if isinstance(step, Workflow) or d.reused or "submitting" not in d.timestamps:
        return paths
    root = "shared" if d.backend == "slurm" else "local"
    base = f"{root}/attempts/{d.attempt_id}"
    for name in ("stdout", "stderr", "exit", "payload.sh"):
        paths[name] = f"{base}/{name}"
    if step.timeout is not None:
        paths["timeout"] = f"{base}/timeout.log"
    if d.batch_token:
        batch_base = f"shared/batches/{d.batch_token}"
        paths["map"] = f"{batch_base}/index.json"
        paths["wrapper"] = f"{batch_base}/run.sh"
        if d.job_id:
            for ext in ("out", "err"):
                paths["slurm_" + ext] = f"{batch_base}/slurm-{d.job_id}.{ext}"
    else:
        paths["wrapper"] = f"{base}/run.sh"
        paths["callback"] = f"{base}/callback.log"
    return paths


def _files(
    step: Task | Workflow,
    row: Row,
    current: dict[str, Row],
    d: StepDiagnostic,
    history: list[DiagnosticEvent],
) -> None:
    for role, phase in (("inputs", "staging"), ("outputs", "verification")):
        facts: list[Row] = next(
            (
                e.evidence["files"]
                for e in reversed(history)
                if e.source == phase and "files" in e.evidence
            ),
            [],
        )
        hashes = json.loads(row[role] or "{}")
        items = step.inputs if role == "inputs" else step.outputs
        for i, item in enumerate(items):
            path = str(getattr(item, "destination", None) or getattr(item, "path", None))
            if i < len(facts):
                check = FileCheck.model_validate(facts[i])
            else:
                check = FileCheck(
                    path=path,
                    status="unknown"
                    if path in hashes or any(e.source == "legacy" for e in history)
                    else "not_checked",
                )
                if path in hashes:
                    check.sha256 = hashes[path].removeprefix("directory:")
            if check.producer:
                check.producer_attempt = current[check.producer]["attempt"]
            getattr(d, role).append(check)
        getattr(d, role).extend(FileCheck.model_validate(f) for f in facts[len(items) :])


def _step(
    db: Store,
    address: str,
    current: dict[str, Row],
    history: list[DiagnosticEvent],
    observations: dict[str, Row],
) -> StepDiagnostic:
    row = current[address]
    step = (
        Task.model_validate_json(row["specification"])
        if row.get("specification")
        else db.steps[address]
    )
    assert step.scheduler
    code = row["exit_code"]
    d = StepDiagnostic(
        address=address,
        occurrence_id=row["id"],
        parent_result_id=step.restart.result if isinstance(step, Task) and step.restart else None,
        attempt_id=row["attempt"],
        attempt_number=row.get("number", 1),
        checkpoints=_portable_checkpoints(row.get("checkpoints", {})),
        kind="task" if isinstance(step, Task) else "workflow",
        backend=step.scheduler.backend,
        state=row["state"],
        reused=bool(row["reused"]),
        exit_code=code if code is not None and code >= 0 else None,
        job_id=row.get("job_id"),
        batch_token=row.get("batch_token"),
        array_index=row.get("array_index"),
        scheduler_state=row.get("scheduler_state"),
        cluster=row.get("cluster"),
        observations=observations,
        request=step.scheduler.model_dump(mode="json"),
    )
    d._detail = row["detail"]
    for e in history:
        facts = e.evidence
        if e.state != "observation":
            d.timestamps[e.state] = e.timestamp
        if "archives" in facts:
            d.archives.update(facts["archives"])
        if e.state == "succeeded" and "result_id" in facts:
            d.result_id = facts["result_id"]
        if "previous_attempt" in facts:
            d.prior_attempt = facts["previous_attempt"]
        if e.source == "fork":
            d.prior_attempt = facts.get("prior_attempt")
        if "phase_seconds" in facts:
            d.durations_seconds[e.source] = facts["phase_seconds"]
        if "wrapper_returncode" in facts:
            d.wrapper_returncode = facts["wrapper_returncode"]
            if d.wrapper_returncode is not None and d.wrapper_returncode < 0:
                d.signal = -d.wrapper_returncode
            d.durations_seconds["wrapper"] = facts["elapsed_seconds"]
        if "receipt" in facts:
            d.receipt = facts["receipt"]
        if e.state == "failed":
            d.phase = e.source
            d.reason = facts.get("reason")
            if not d.reason:
                if e.source == "operator":
                    d.reason = "operator_confirmed"
                elif e.source == "submission":
                    d.reason = "submission_failed"
                elif d.scheduler_state in batch.FAILED:
                    d.phase = "scheduler"
                    d.reason = "slurm_" + str(d.scheduler_state).lower()
                elif d.exit_code:
                    d.phase = "execution"
                    d.reason = "nonzero_exit"
                elif e.source == "legacy":
                    d.reason = "legacy_failure"
    if d.receipt == "valid":
        # Earlier missing or invalid receipts remain visible in the event history.
        d.observations.pop("receipt", None)
    if isinstance(step, Task):
        d.payload_sha256 = digest(batch.render(step))
    d.paths = _paths(step, d, bool(db.shared))
    if row.get("archived"):
        root = "shared" if db.shared else "local"
        d.paths["workspace"] = f"{root}/attempts/{d.attempt_id}/work"
    _files(step, row, current, d, history)
    obs = observations.get("scheduler", {})
    if d.state in batch.IN_FLIGHT:
        if d.backend == "slurm":
            if not d.job_id:
                d.reason = "unconfirmed_submission"
            elif obs.get("availability") == "query_failed":
                d.reason = "scheduler_query_failed"
            elif obs.get("availability") == "delayed":
                d.reason = "awaiting_accounting"
            elif obs.get("state") == "COMPLETED" and d.receipt != "valid":
                d.scheduler_state = "COMPLETED"
                d.reason = f"receipt_{d.receipt}"
            elif d.scheduler_state == "PENDING":
                d.reason = "pending_allocation"
            else:
                d.reason = "awaiting_scheduler_completion"
        elif "unresolved" in d.timestamps or d.receipt:
            d.reason = f"receipt_{d.receipt or 'unknown'}"
        elif d.state == "submitting":
            d.reason = "launch_unconfirmed"
    return d


def _causes(db: Store, steps: dict[str, StepDiagnostic], status: str) -> None:
    """Reconstruct relationships from the same immutable tree and committed outcomes."""
    children: dict[str, list[StepDiagnostic]] = defaultdict(list)
    for address, d in steps.items():
        children[address.rpartition("/")[0]].append(d)
    for address, d in steps.items():
        group = db.steps[address]
        if not isinstance(group, Workflow):
            continue
        members = children[address]
        failed = [m.address for m in members if m.state == "failed"]
        passed = sum(m.state == "succeeded" for m in members)
        required = {"one": 1, "none": 0, "all": len(members)}[group.success]
        d.policy = {
            "mode": group.mode,
            "required": required,
            "successful": passed,
            "total": len(members),
            "failure": group.failure,
            "success": group.success,
            "max_parallel": group.max_parallel,
        }
        if d.state == "failed" and not d.reason and failed:
            d.caused_by = failed
            d.reason = "child_failure" if group.failure == "stop" else "threshold_not_met"
            d.phase = "policy"
            d.inferred = True
        predecessor = None
        for child in members:
            child.tolerated = d.tolerated or (
                child.state == "failed" and group.failure == "continue" and passed >= required
            )
            if child.state == "skipped":
                child.caused_by = failed or [address]
                child.reason = "parent_stop_policy" if failed else "parent_unavailable"
                child.inferred = True
            elif child.state == "waiting":
                child.inferred = True
                if status == "paused":
                    child.reason = "paused"
                elif d.state != "active":
                    child.reason = "waiting_for_parent"
                    child.caused_by = [address]
                elif group.mode == "serial" and predecessor:
                    child.reason = "waiting_for_predecessor"
                    child.caused_by = [predecessor]
                else:
                    child.reason = "admission_limit"
            elif child.state not in TERMINAL and predecessor is None:
                predecessor = child.address
    for d in steps.values():
        if status == "cancelling" and d.state not in TERMINAL:
            d.reason = "cancellation_pending"
        elif d.state == "failed" and not d.reason:
            d.reason = "unknown_failure"
        elif d.state == "cancelled":
            d.reason = "cancelled"
        elif d.state in {"retry", "retrying"}:
            d.reason = "awaiting_retry"
        elif d.state in {"checking", "verify"}:
            d.reason = "output_verification"
        elif d.state in {"ready", "executable"}:
            d.reason = "awaiting_dispatch"
        elif d.state == "staging":
            d.reason = "input_staging"


def diagnose(
    directory: Path, *, step: str | None = None, attempt: str | None = None, refresh: bool = False
) -> DiagnosticReport:
    """Inspect saved evidence. Explicit refresh writes observations only, never transitions."""
    db = Store(directory)
    if step is not None and step not in db.steps:
        raise ValueError("Expected a full step address")
    if refresh:
        if attempt is not None:
            with db.read() as c:
                match = c.exec_driver_sql(
                    "SELECT address FROM steps WHERE attempt=?", (attempt,)
                ).scalar_one_or_none()
            if not isinstance(match, str) or not match or (step is not None and match != step):
                raise ValueError("Refresh requires a current attempt matching the step")
            step = match
        accounting.refresh(db, step)
    run, current, events, observations = _events(db, attempt)
    if attempt is not None:
        match = next((a for a, r in current.items() if r["attempt"] == attempt), None)
        if not match or (step is not None and step != match):
            raise ValueError("Unknown attempt or mismatched step")
        step = match
    snapshot = json.loads(run["snapshot"])
    history: dict[str, list[DiagnosticEvent]] = defaultdict(list)
    for e in events:
        if e.address and e.attempt_id in (None, current[e.address]["attempt"]):
            history[e.address].append(e)
    records = {
        a: _step(db, a, current, history[a], observations[r["attempt"]]) for a, r in current.items()
    }
    for addr, record in records.items():
        record.requested_wallclock_seconds = (
            record.request.get("wallclock")
            # Before attempt binding, a saved specification signalled a retry
            # override. New runs also save the first attempt's frozen payload;
            # its serialised Slurm profile has lost the unrounded request.
            if current[addr].get("specification") and (not db.bound or record.attempt_number > 1)
            else snapshot.get("requested_seconds", {}).get(addr)
        )
    _causes(db, records, run["status"])
    log.debug("Read %s steps and %s events for %s", len(records), len(events), run["id"])
    report = DiagnosticReport(
        run_id=run["id"],
        prior_run_id=run["prior"],
        status=run["status"],
        generated_at=now(),
        workflow_sha256=run["digest"],
        package_version=snapshot["package"],
        adapter=snapshot["adapter"],
        python_version=snapshot.get("python"),
        specification_files=sorted({Path(path).name for path in snapshot["origins"].values()}),
        through_event=events[-1].seq if events else 0,
        counts=dict(Counter(d.state for d in records.values() if d.kind == "task")),
        steps=[records[step]] if step else list(records.values()),
        events=[
            e
            for e in events
            if (not step or e.address == step)
            and (attempt is None or e.attempt_id in (None, attempt))
        ],
    )
    report._roots = {"local": db.directory, "shared": db.shared or db.directory}
    return report


def export_diagnostics(
    directory: Path, *, step: str | None = None, attempt: str | None = None, refresh: bool = False
) -> Path:
    """Publish an owner-only snapshot directory atomically, independent of run progression."""
    report = diagnose(directory, step=step, attempt=attempt, refresh=refresh)
    root = directory.resolve() / "diagnostics"
    root.mkdir(mode=0o700, exist_ok=True)
    if root.is_symlink():
        raise ValueError("Refusing a linked diagnostics directory")
    staging = Path(tempfile.mkdtemp(dir=root))
    target = root / f"report-{report.through_event}-{uuid4().hex}"
    try:
        for name, data in (
            ("report.json", report.model_dump_json(indent=2)),
            ("schema.json", json.dumps(DiagnosticReport.model_json_schema(), indent=2)),
        ):
            (staging / name).write_text(data + "\n", encoding="utf-8")
        with (staging / "events.jsonl").open("w", encoding="utf-8") as stream:
            for event in report.events:
                stream.write(event.model_dump_json() + "\n")
        for path in staging.iterdir():
            path.chmod(0o600)
        os.rename(staging, target)
    except BaseException:
        shutil.rmtree(staging, ignore_errors=True)
        raise
    return target


def render_report(
    report: DiagnosticReport, *, detailed: bool = False, problems_only: bool = False
) -> str:
    """Render full paths on separate lines so a narrow terminal cannot truncate them."""
    totals = ", ".join(f"{n} {state}" for state, n in sorted(report.counts.items()))
    lines = [f"{report.status.upper()}  {report.run_id}  tasks: {totals or 'none'}"]
    grouped: dict[tuple[str | None, str | None], list[StepDiagnostic]] = defaultdict(list)
    other = []
    for d in report.steps:
        if d.state == "failed" and d.phase != "policy":
            grouped[d.phase, d.reason].append(d)
        else:
            other.append(d)
    headings = {}
    ordered = []
    for (phase, reason), causes in grouped.items():
        headings[causes[0].address] = (
            f"\n{phase or 'failure'}  {(reason or 'unknown').replace('_', ' ')}  ({len(causes)})"
        )
        ordered.extend(causes)
    preview = False
    for d in ordered + other:
        if d.address in headings:
            lines.append(headings[d.address])
        if problems_only and d.state not in {"failed", "skipped", "cancelled"} and not d.reason:
            continue
        line = f"  {d.state:<11} {d.address}"
        if d.tolerated and d.state == "failed":
            line += "  (tolerated)"
        if d.reason and d.address not in headings and d.reason != "cancelled":
            line += "  " + d.reason.replace("_", " ")
        if d.caused_by:
            line += "  ← " + ", ".join(d.caused_by)
        if d.exit_code is not None:
            line += f"  Bash exit {d.exit_code}"
        if d.signal:
            line += f"  signal {d.signal}"
        if d.job_id:
            line += f"  Slurm {d.job_id} {d.scheduler_state or ''}"
        scheduler = d.observations.get("scheduler", {})
        if scheduler.get("reason") and d.scheduler_state == "PENDING":
            line += f"  {scheduler['reason']}"
        lines.append(line)
        if d.attempt_number > 1:
            lines.append(f"    attempt number  {d.attempt_number}")
        for name, checkpoint in d.checkpoints.items():
            lines.append(f"    checkpoint  {name}  {checkpoint['status']}")
        if d.parent_result_id:
            lines.append(f"    restart from  {d.parent_result_id}")
        for name, location in d.archives.items():
            lines.append(f"    archive {name}  {location}")
        if d.result_id:
            lines.append(f"    result  {d.result_id}")
        if d.policy:
            p = d.policy
            lines.append(
                f"    {p['successful']}/{p['total']} succeeded, {p['required']} required, {p['failure']} on failure"
            )
        if d._detail:
            lines.append(f"    {d._detail}")
        for check in d.inputs + d.outputs:
            if detailed or check.status == "failed":
                lines.append(
                    f"    {check.status}  {report.path(d.paths['workspace']) / check.path}"
                )
        if d.reason == "unconfirmed_submission":
            lines.append(f"    Check scheduler records for {d.batch_token} before taking action.")
        if d.reason and d.state in batch.IN_FLIGHT:
            preview = True
        if detailed:
            lines.append(f"    attempt  {d.attempt_id}")
            if d.inferred:
                lines.append("    Explanation inferred from the saved tree and policy.")
            if d.timestamps:
                lines.append(f"    last event  {max(d.timestamps.values())}")
            if d.kind == "task" and d.request.get("wallclock") is not None:
                lines.append(
                    f"    wallclock  requested {d.requested_wallclock_seconds or 'unknown'}s  effective {d.request['wallclock']}s"
                )
            if d.batch_token:
                lines.append(f"    batch  {d.batch_token}")
            if d.durations_seconds:
                lines.append(
                    "    " + "  ".join(f"{k} {v:.3f}s" for k, v in d.durations_seconds.items())
                )
            if d.receipt:
                lines.append(f"    receipt  {d.receipt}")
        for source, obs in d.observations.items():
            if detailed or source != "scheduler":
                lines.append(f"    {source}  {obs['availability']}  {obs['observed_at']}")
                values = obs.get("allocation", obs)
                keys = (
                    "state",
                    "reason",
                    "state_reason",
                    "job_state",
                    "exit",
                    "derived_exit",
                    "elapsed_seconds",
                    "limit_minutes",
                    "total_cpu",
                    "allocated_tres",
                    "nodes",
                )
                for k in keys:
                    if values.get(k) is not None:
                        lines.append(f"      {k}  {values[k]}")
                for item in obs.get("steps", []):
                    lines.append(
                        f"      {item.get('raw_id')}  CPU {item.get('total_cpu') or item.get('average_cpu') or 'unknown'}  MaxRSS {item.get('max_rss') or 'unknown'}"
                    )
        if detailed:
            lines.append("    Expected paths (existence not checked)")
        for key, path in d.paths.items():
            if detailed or (d.state == "failed" and key in {"stdout", "stderr", "slurm_err"}):
                lines.append(f"    {key}  {report.path(path)}")
    if preview:
        lines.append(
            "Preview: " + shlex.join(["common-workflows", "reconcile", str(report._roots["local"])])
        )
    return "\n".join(lines)
