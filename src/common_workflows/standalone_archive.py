"""Prepare standalone archives from saved, successful task evidence."""

import json
import os
import tomllib
from pathlib import Path
from typing import Any

from . import api, archiving
from .archive_worker import ArchiveRequest
from .files import _directory, _fingerprint, _within
from .models import Archive, SlurmScheduler, Task, Workflow
from .store import Store, run_row, step_row


def _merge(base: dict[str, Any], overlay: dict[str, Any]) -> dict[str, Any]:
    result = dict(base)
    for key, value in overlay.items():
        result[key] = _merge(result.get(key, {}), value) if isinstance(value, dict) else value
    return result


def configuration(path: Path | None) -> dict[str, Any]:
    global_path = (
        Path(os.environ.get("XDG_CONFIG_HOME", Path.home() / ".config"))
        / "common-workflows/config.toml"
    )
    result: dict[str, Any] = {}
    for source in ([global_path] if global_path.is_file() else []) + ([path] if path else []):
        with source.open("rb") as stream:
            values = tomllib.load(stream)
        # File-based paths belong to the file that declares them.
        archive = values.get("archive", {})
        for key in ("destination", "job_directory", "shared_directory"):
            if key in archive:
                archive[key] = str(source.resolve().parent / archive[key])
        result = _merge(result, values)
    return result


def prepare(
    directory: Path, options: dict[str, Any], config: Path | None
) -> tuple[ArchiveRequest, SlurmScheduler | None, dict[str, Any]]:
    settings = configuration(config)
    values = _merge(
        settings.get("archive", {}), {k: v for k, v in options.items() if v is not None and v != ()}
    )
    allowed = (
        set(Archive.model_fields)
        | (set(SlurmScheduler.model_fields) - {"backend"})
        | {"step", "slurm", "scheduler_profile", "job_directory", "shared_directory"}
    )
    if unknown := set(values) - allowed:
        raise ValueError(f"Unknown archive settings: {sorted(unknown)}")
    address = values.get("step")
    if not address or not values.get("destination"):
        raise ValueError("Supply --step and --destination, or configure them in [archive]")
    profile_fields = {
        k: values[k]
        for k in (
            "name",
            "destination",
            "outputs",
            "include",
            "exclude",
            "compression",
            "container",
            "contents",
        )
        if k in values
    }
    profile_fields.setdefault("name", "default")
    profile = Archive.model_validate(profile_fields)
    db = Store(directory)
    db.check_mount()
    with db.read() as c:
        row = step_row(c, address)
        run = run_row(c)
    if row["state"] != "succeeded" or not row["outputs"]:
        raise ValueError("Archive source must be a successful attempt with verified outputs")
    task = db.steps[address]
    request = ArchiveRequest(
        directory=_directory(task, db.workspace),
        outputs=json.loads(row["outputs"]),
        run_id=run["id"],
        address=address,
        attempt=row["attempt"],
        profiles=[profile],
    )
    archiving._verify(
        request.directory,
        {
            Path(k): v
            for k, v in request.outputs.items()
            if profile.outputs is None or Path(k) in profile.outputs
        },
    )
    target, selected, _ = archiving._step_archive(
        profile,
        request.outputs,
        request.directory,
        run_id=request.run_id,
        address=address,
        attempt=request.attempt,
    )
    archiving._verify(request.directory, selected)
    for protected in (db.directory, db.shared, request.directory):
        if protected and (
            profile.destination.is_relative_to(protected)
            or protected.is_relative_to(profile.destination)
        ):
            raise ValueError("Archive destination must be separate from source run and workspace")
    scheduler = None
    if values.get("slurm"):
        name = values.get("scheduler_profile", "default")
        profiles = settings.get("slurm", {})
        if name not in profiles and name != "default":
            raise ValueError(f"Unknown Slurm scheduler profile: {name}")
        scheduler_values = dict(profiles.get(name, {}))
        scheduler_values.update(
            {k: values[k] for k in SlurmScheduler.model_fields if k in values and k != "name"}
        )
        scheduler_values.setdefault("name", name)
        scheduler = SlurmScheduler.model_validate(scheduler_values)
    inventory: dict[Path, str] = {}
    for key in profile.outputs or [Path(k) for k in request.outputs]:
        _fingerprint(_within(request.directory, key), inventory)
    members = {p.relative_to(request.directory) for p in inventory}
    unmatched = [
        str(pattern)
        for pattern in [*profile.include, *profile.exclude]
        if not any(archiving._matches(p, pattern) for p in members)
    ]
    if target.exists():
        archiving._validate_profile(
            target,
            archiving._manifest(
                selected,
                {
                    "run_id": request.run_id,
                    "address": request.address,
                    "attempt": request.attempt,
                    "name": profile.name,
                },
            ),
            selected,
            profile,
        )
    preview = {
        "source": {
            "run_id": request.run_id,
            "address": address,
            "attempt": request.attempt,
            "directory": str(request.directory),
        },
        "destination": str(target),
        "selected": {str(k): v for k, v in selected.items()},
        "excluded": sorted(
            str(p)
            for p in members
            if p not in selected and not any(q.is_relative_to(p) for q in selected)
        ),
        "unmatched_patterns": unmatched,
        "existing": target.exists(),
        "profile": profile.model_dump(mode="json"),
        "scheduler": scheduler.model_dump(mode="json") if scheduler else None,
        "sbatch_args": scheduler.sbatch_args() if scheduler else [],
        "job_directory": values.get("job_directory"),
        "shared_directory": values.get("shared_directory"),
    }
    return request, scheduler, preview


def create(
    request: ArchiveRequest, scheduler: SlurmScheduler | None, preview: dict[str, Any]
) -> dict[str, Any]:
    if scheduler is None:
        profile = request.profiles[0]
        target = archiving.publish(
            profile,
            request.directory,
            request.outputs,
            run_id=request.run_id,
            address=request.address,
            attempt=request.attempt,
        )
        return {"status": "published", "destination": str(target)}
    if not preview.get("job_directory") or not preview.get("shared_directory"):
        raise ValueError("Slurm archiving requires --job-directory and --shared-directory")
    # Freeze filtered members so later verification does not need the source tree.
    selected = preview["selected"]
    profile = request.profiles[0].model_copy(
        update={"outputs": [Path(k) for k in selected], "include": [], "exclude": []}
    )
    request = request.model_copy(update={"outputs": selected, "profiles": [profile]})
    payload = request.model_dump_json()
    command = (
        "\"${CW_ARCHIVE_PYTHON:-python3}\" -m common_workflows.archive_worker <<'CW_ARCHIVE_REQUEST'\n"
        + payload
        + "\nCW_ARCHIVE_REQUEST"
    )
    workflow = Workflow(
        name="archive", tasks=[Task(name="publish", commands=[command], scheduler=scheduler)]
    )
    run = api.conduct(
        workflow,
        directory=Path(preview["job_directory"]),
        shared_directory=Path(preview["shared_directory"]),
    )
    return {
        "status": run.status,
        "job_directory": str(run.directory),
        "destination": preview["destination"],
        "jobs": {
            a: r["job_id"]
            for a, r in api.inspect_run(run.directory)["steps"].items()
            if r.get("job_id")
        },
    }


def status(directory: Path) -> dict[str, Any]:
    db = Store(directory)
    task = db.steps["archive/publish"]
    assert isinstance(task, Task)
    payload = task.commands[0].split("\n", 1)[1].rsplit("\nCW_ARCHIVE_REQUEST", 1)[0]
    request = ArchiveRequest.model_validate_json(payload)
    saved = api.inspect_run(directory)
    result = {
        "status": saved["status"],
        "publication": "unconfirmed",
        "job_directory": str(directory),
    }
    if saved["status"] == "succeeded":
        profile = request.profiles[0]
        target, selected, provenance = archiving._step_archive(
            profile,
            request.outputs,
            request.directory,
            run_id=request.run_id,
            address=request.address,
            attempt=request.attempt,
        )
        archiving._validate_profile(
            target, archiving._manifest(selected, provenance), selected, profile
        )
        result.update(publication="verified", destination=str(target))
    return result
