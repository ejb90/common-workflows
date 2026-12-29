"""Bridge immutable results and per-attempt workspaces on the submission host."""

import hashlib
import json
from pathlib import Path

from sqlalchemy import Connection

from .engine import Steps
from .files import _copy, _directory, _fingerprint, _within, check_inputs, stage
from .models import IteratorInput, RemoteStoreConfig, SharedStoreConfig, Task, Workflow, _disjoint
from .results import LocalResultStore, ResultStore, SharedResultStore, SimulationResult, artifact
from .store import Row, Store, run_row


def repository(steps: Steps) -> ResultStore:
    root = next(iter(steps.values()))
    assert isinstance(root, Workflow) and root.result_store is not None
    location = root.result_store
    if isinstance(location, SharedStoreConfig):
        return SharedResultStore(location.root, location.identity)
    if isinstance(location, RemoteStoreConfig):
        from .remote import RemoteResultStore

        return RemoteResultStore(location.url)
    return LocalResultStore(location)


def published(c: Connection) -> dict[str, str]:
    """Use the successful transition, including its original ID across repeated forks."""
    if not c.info.get("diagnostics"):
        return {}
    return {
        address: data["result_id"]
        for address, raw in c.exec_driver_sql(
            """SELECT e.address,d.data FROM events e JOIN event_evidence d USING(seq)
               WHERE e.state='succeeded' AND d.source IN ('fork','verification')
               AND d.data LIKE '%"result_id"%' """
        )
        if "result_id" in (data := json.loads(raw))
    }


def prepare(
    address: str,
    steps: Steps,
    workspace: Path,
    checks: list[Row] | None = None,
    *,
    validate_only: bool = False,
    reused: bool = False,
    capture: Path | None = None,
    candidate: bytes | None = None,
) -> dict[str, str]:
    """Verify or stage ordinary inputs, inherited inputs and writable restart artifacts."""
    evidence = (
        check_inputs(address, steps, workspace)
        if validate_only
        else stage(address, steps, workspace, checks)
    )
    task = steps[address]
    for item in task.inputs:
        if not isinstance(item, IteratorInput):
            continue
        if candidate is None:
            raise ValueError("Iterator input requires a committed candidate")
        target = _within(_directory(task, workspace), item.destination)
        digest = hashlib.sha256(candidate).hexdigest()
        if not validate_only:
            target.parent.mkdir(parents=True, exist_ok=True)
            with target.open("xb") as stream:
                stream.write(candidate)
        if _fingerprint(target) != digest:
            raise ValueError("Staged iterator candidate changed")
        evidence[str(item.destination)] = digest
        if checks is not None:
            checks.append(
                {
                    "path": str(item.destination),
                    "mode": "candidate",
                    "status": "passed",
                    "sha256": digest,
                }
            )
    if not isinstance(task, Task) or not (task.restart or task.result):
        return evidence
    directory = _directory(task, workspace)
    restart_paths: set[Path] = set()
    if restart := task.restart:
        store = repository(steps)
        parent = store.get(restart.result)
        inputs = [k for k in parent.inputs if restart.include_inputs and k not in evidence]
        names = list(parent.artifacts) if restart.artifacts is None else restart.artifacts
        if unknown := set(names) - parent.artifacts.keys():
            raise ValueError(f"Unknown restart artifacts: {sorted(unknown)}")
        restart_paths = {parent.artifacts[name].path for name in names}
        outputs = {o.path for o in task.outputs}
        # Only a named restart artifact may be updated in place by a task.
        _disjoint([Path(k) for k in [*evidence, *inputs]] + list(restart_paths | outputs))
        if validate_only:
            store.verify_selected(parent.id, inputs=inputs, artifacts=names)
        else:
            # A fork restores completed outputs from its prior workspace below.
            selected = [n for n in names if not reused or parent.artifacts[n].path not in outputs]
            store.materialize(parent.id, directory, inputs=inputs, artifacts=selected)
        for item in [*(parent.inputs[k] for k in inputs), *(parent.artifacts[n] for n in names)]:
            evidence[str(item.path)] = item.fingerprint
            if checks is not None:
                checks.append(
                    {
                        "path": str(item.path),
                        "kind": item.kind,
                        "size_bytes": item.size_bytes,
                        "sha256": item.sha256,
                        "status": "passed",
                        "mode": "restart_artifact"
                        if item.path in restart_paths
                        else "restart_input",
                    }
                )
    if capture is not None and task.result and task.result.include_inputs:
        # The payload can overwrite or remove its inputs. Freeze their original bytes now.
        for key, digest in evidence.items():
            path = Path(key)
            if path in restart_paths:
                continue
            source = directory / path
            if source.is_symlink():  # An explicitly linked ordinary input.
                source = source.resolve(strict=True)
            target = _within(capture, path)
            _copy(source, target)
            if _fingerprint(target) != digest:
                raise ValueError(f"Input changed while capturing: {key}")
    return evidence


def publish(db: Store, task: Task, row: Row, outputs: dict[str, str]) -> str:
    """Publish after verification, using the durable attempt ID for replay."""
    spec = task.result
    assert spec is not None
    attempt = row["attempt"]
    with db.read() as c:
        run_id = run_row(c)["id"]
        raw = c.exec_driver_sql(
            "SELECT data FROM event_evidence WHERE attempt=? AND source='staging' ORDER BY seq DESC LIMIT 1",
            (attempt,),
        ).scalar_one()
    captured = _within(db.directory, Path("result-inputs") / attempt)
    directory = _directory(task, db.workspace)
    hashes = json.loads(row["inputs"])
    inputs = {
        key: artifact(captured, Path(key), hashes[key]) for key in json.loads(raw)["result_inputs"]
    }
    result = SimulationResult(
        id=attempt,
        attempt=attempt,
        run_id=run_id,
        address=row["address"],
        parent_id=task.restart.result if task.restart else None,
        name=spec.name,
        metadata=spec.metadata,
        inputs=inputs,
        artifacts={
            name: artifact(directory, path, outputs[str(path)])
            for name, path in spec.artifacts.items()
        },
    )
    return repository(db.steps).publish(result, captured, directory).id
