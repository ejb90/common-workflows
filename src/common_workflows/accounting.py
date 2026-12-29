"""Optional, identity-checked Slurm evidence. Never drives workflow decisions."""

import json
import logging
import re
from datetime import UTC, datetime
from itertools import batched
from typing import Any

from . import slurm
from .store import Row, Store, now, observe, rows

log = logging.getLogger(__name__)
FIELDS = (
    "JobID,JobIDRaw,JobName,Cluster,State,ExitCode,DerivedExitCode,Submit,Eligible,Start,End,"
    "ElapsedRaw,TimelimitRaw,ReqTRES,AllocTRES,CPUTimeRAW,TotalCPU,MaxRSS,MaxDiskRead,"
    "MaxDiskWrite,ConsumedEnergyRaw,NodeList,Account,Partition,QOS,Reason,"
    "MaxRSSNode,MaxRSSTask,TRESUsageInMax,TRESUsageOutMax"
)
BASE = "JobID,JobIDRaw,JobName,Cluster,State,ExitCode,ElapsedRaw"
NAMES = [
    "job_id",
    "raw_id",
    "name",
    "cluster",
    "state",
    "exit",
    "derived_exit",
    "submitted",
    "eligible",
    "start",
    "end",
    "elapsed_seconds",
    "limit_minutes",
    "requested_tres",
    "allocated_tres",
    "allocated_cpu_seconds",
    "total_cpu",
    "max_rss",
    "max_disk_read",
    "max_disk_write",
    "energy_joules",
    "nodes",
    "account",
    "partition",
    "qos",
    "reason",
    "max_rss_node",
    "max_rss_task",
    "tres_usage_in_max",
    "tres_usage_out_max",
]


def _availability(exc: Exception) -> str:
    text = str(exc).lower()
    if "cannot launch" in text or "unrecognized" in text or "invalid field" in text:
        return "unsupported"
    if "denied" in text or "access" in text:
        return "permission_denied"
    return "query_failed"


def _exit(raw: str) -> Row:
    match = re.fullmatch(r"(\d+):(\d+)", raw)
    if not match:
        raise ValueError("Invalid Slurm exit pair")
    return {"status": int(match[1]), "signal": int(match[2])}


def _decode(line: str, fields: str) -> Row:
    values = dict(zip(fields.split(","), line.split("|"), strict=True))
    result: Row = {}
    for key, name in zip(FIELDS.split(","), NAMES, strict=True):
        value = values.get(key, "").strip()
        if value in {"", "Unknown", "N/A", "None", "(null)"}:
            result[name] = None
        elif name in {"exit", "derived_exit"}:
            result[name] = _exit(value)
        elif name in {"elapsed_seconds", "allocated_cpu_seconds", "limit_minutes", "energy_joules"}:
            result[name] = int(value) if value.isdecimal() else None
        elif name in {"submitted", "eligible", "start", "end"}:
            parsed = datetime.fromisoformat(value)
            if parsed.tzinfo is None:
                parsed = parsed.replace(tzinfo=UTC)
            result[name] = parsed.astimezone(UTC).isoformat().replace("+00:00", "Z")
        else:
            result[name] = value
    for key, name in (("submitted", "queue_seconds"), ("eligible", "eligible_wait_seconds")):
        if result[key] and result["start"]:
            delay = (
                datetime.fromisoformat(result["start"]) - datetime.fromisoformat(result[key])
            ).total_seconds()
            if delay >= 0:
                result[name] = delay
    return result


def _history(jobs: dict[str, Row], cluster: str | None) -> dict[str, Row]:
    """Match the allocation before using any .batch, .extern or srun rows."""
    args = (
        *slurm._route(cluster),
        "--noheader",
        "--parsable2",
        "--array",
        "--jobs=" + ",".join(jobs),
    )
    fields = FIELDS
    try:
        text = slurm._run("sacct", *args, "--format=" + fields)
    except slurm.SchedulerError as exc:
        if _availability(exc) != "unsupported":
            raise
        fields = BASE
        text = slurm._run("sacct", *args, "--format=" + fields)
    allocations: dict[str, list[Row]] = {i: [] for i in jobs}
    children: dict[str, list[Row]] = {i: [] for i in jobs}
    for line in text.splitlines():
        key, sep, _ = line.partition("|")[0].strip().partition(".")
        if key not in jobs:
            continue
        item = _decode(line, fields)
        (children if sep else allocations)[key].append(item)
    result: dict[str, Row] = {}
    for key, row in jobs.items():
        matches = allocations[key]
        if not matches:
            result[key] = {"availability": "delayed"}
            continue
        allocation = matches[0]
        raw = allocation["raw_id"]
        if (
            len(matches) != 1
            or allocation.pop("name") != row["batch_token"]
            or not raw
            or not raw.isdecimal()
            or not allocation["cluster"]
            or (row.get("cluster") and allocation["cluster"] != row["cluster"])
        ):
            result[key] = {"availability": "identity_conflict"}
            continue
        steps = []
        for step in children[key]:
            step.pop("name")
            suffix = step["job_id"].partition(".")[2]
            if (
                re.fullmatch(r"batch|extern|[0-9]+", suffix)
                and step["raw_id"] == f"{raw}.{suffix}"
                and step["cluster"] == allocation["cluster"]
            ):
                steps.append(step)
        result[key] = {
            "availability": "available",
            "allocation": allocation,
            "steps": steps,
            "coverage": "full" if fields == FIELDS else "basic",
        }
    return result


def _number(value: Any) -> int | None:
    if isinstance(value, dict):
        value = value.get("number") if value.get("set") else None
    return value if type(value) is int else None


def _controller(row: Row) -> Row:
    job = row["job_id"]
    route = slurm._route(row.get("cluster"))
    matches: list[Row]
    try:
        response = json.loads(slurm._run("scontrol", *route, "--json", "show", "job", job))
    except (slurm.SchedulerError, json.JSONDecodeError):
        # Read only simple, space-free fields on older clients.
        lines = slurm._run("scontrol", *route, "-o", "show", "job", job)
        matches = []
        for line in lines.splitlines():
            fields = dict(token.split("=", 1) for token in line.split() if "=" in token)
            key = fields.get("JobId")
            if "ArrayJobId" in fields:
                key = f"{fields['ArrayJobId']}_{fields.get('ArrayTaskId')}"
            if key == job and fields.get("JobName") == row["batch_token"]:
                matches.append(
                    {
                        "raw_id": fields.get("JobId"),
                        "state_reason": fields.get("Reason"),
                        "nodes": fields.get("NodeList"),
                        "partition": fields.get("Partition"),
                        "format": "text",
                    }
                )
    else:
        if not isinstance(response, dict) or response.get("errors"):
            raise ValueError("Invalid controller response")
        meta = response.get("meta", {})
        matches = []
        for item in response["jobs"]:
            parent = _number(item.get("array_job_id"))
            index = _number(item.get("array_task_id"))
            raw = _number(item.get("job_id"))
            key = f"{parent}_{index}" if parent else str(raw)
            if key != job or item.get("name") != row["batch_token"] or raw is None:
                continue
            if row.get("cluster") and row["cluster"] != item.get("cluster"):
                continue
            matches.append(
                {
                    "raw_id": str(raw),
                    "format": "json",
                    "parser": meta.get("plugin", {}).get("data_parser"),
                    "version": meta.get("slurm", {}).get("release"),
                    "limit_minutes": _number(item.get("time_limit")),
                    **{
                        k: item.get(k)
                        for k in (
                            "cluster",
                            "account",
                            "partition",
                            "qos",
                            "nodes",
                            "restart_cnt",
                            "state_reason",
                            "job_state",
                        )
                    },
                }
            )
    if len(matches) != 1:
        return {"availability": "identity_conflict" if matches else "unavailable"}
    return {"availability": "available", **matches[0]}


def _samples(raw_id: str, cluster: str | None) -> Row:
    slurm._validate_id(raw_id)
    args = (
        "--allsteps",
        "--noheader",
        "--parsable2",
        "--jobs=" + raw_id,
        "--format=JobID,AveCPU,MaxRSS",
    )
    try:
        text = slurm._run("sstat", *slurm._route(cluster), *args)
    except slurm.SchedulerError as exc:
        # Clients without --clusters can sample only the verified local controller.
        if (
            not cluster
            or "option" not in str(exc).lower()
            or slurm.submission_identity()[0] != cluster
        ):
            raise
        text = slurm._run("sstat", *args)
    samples = []
    for line in text.splitlines():
        step, cpu, rss = line.split("|")
        if step.partition(".")[0] == raw_id:
            if cpu.startswith("213503982334-"):
                cpu = ""
            samples.append({"raw_id": step, "average_cpu": cpu or None, "max_rss": rss or None})
    return {"availability": "available" if samples else "unavailable", "steps": samples}


ERRORS = (slurm.SchedulerError, ValueError, KeyError, AttributeError, TypeError, OverflowError)


def refresh(db: Store, address: str | None) -> None:
    """Collect once outside SQLite locks, even for settled jobs. No dispatch."""
    if not db.diagnostics:
        raise ValueError("Legacy runs support offline diagnostics only")
    with db.read() as c:
        current = rows(c)

    clusters: dict[str | None, dict[str, Row]] = {}
    for key, row in current.items():
        if (address is None or key == address) and row.get("job_id"):
            clusters.setdefault(row.get("cluster"), {})[row["job_id"]] = row
    if not clusters:
        raise ValueError("No acknowledged Slurm jobs in this selection")
    for cluster, jobs in clusters.items():
        _refresh_cluster(db, cluster, jobs, address)


def _refresh_cluster(
    db: Store, cluster: str | None, jobs: dict[str, Row], address: str | None
) -> None:
    for job in jobs:
        slurm._validate_id(job)
    for group in batched(jobs, 500):
        selected = {key: jobs[key] for key in group}
        at = now()
        log.info("Refreshing accounting for %d Slurm jobs", len(group))
        try:
            data = _history(selected, cluster)
        except ERRORS as exc:
            data = {key: {"availability": _availability(exc)} for key in group}
        extra: dict[str, Row] = {}
        if address:
            row = jobs[group[0]]
            try:
                control = _controller(row)
                extra["scontrol"] = control
                if row["state"] in {"running", "submitted"} and control.get("raw_id"):
                    try:
                        extra["sstat"] = _samples(control["raw_id"], cluster)
                    except ERRORS as exc:
                        extra["sstat"] = {"availability": _availability(exc)}
            except ERRORS as exc:
                extra["scontrol"] = {"availability": _availability(exc)}
        with db.write() as c:
            for job in group:
                observe(c, jobs[job], "sacct", data[job], at)
                for source, facts in extra.items():
                    observe(c, jobs[job], source, facts, at)
