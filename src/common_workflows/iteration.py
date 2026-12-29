"""Validation and file exchange for a single iterator evaluation."""

import hashlib
import json
import math
import os
import shutil
import stat
import tempfile
from pathlib import Path
from typing import Any

from .files import _fingerprint, _within
from .models import (
    MAX_DEPTH,
    MAX_STEPS,
    Input,
    Iterator,
    IteratorInput,
    Observation,
    Scheduler,
    Task,
    Workflow,
    _check_dependencies,
    _disjoint,
)
from .strategies import Candidate, SearchState

_MAX_BYTES = 1024 * 1024


def _body_steps(body: Task | Workflow) -> dict[str, Task | Workflow]:
    # "." is the common parent of relative addresses in a workflow body.
    steps: dict[str, Task | Workflow] = {}
    pending = [(body.address_key if isinstance(body, Task) else ".", body, 1)]
    while pending:
        address, step, depth = pending.pop()
        if depth > MAX_DEPTH or len(steps) >= MAX_STEPS:
            raise ValueError("Iterator body exceeds workflow limits")
        if isinstance(step, Iterator):
            raise ValueError("Nested iterators are not supported")
        if isinstance(step, Workflow) and any(isinstance(i, IteratorInput) for i in step.inputs):
            raise ValueError("Declare candidate inputs on the requesting task")
        if address in steps:
            raise ValueError(f"Duplicate iterator body address {address}")
        steps[address] = step
        for child in reversed(step.children):
            pending.append((str(Path(address) / child.address_key), child, depth + 1))
    return steps


def validate_body(search: Iterator) -> None:
    steps = _body_steps(search.body)
    _check_dependencies(steps)
    if (search.mode, search.success, search.failure) != ("serial", "all", "stop"):
        raise ValueError("Iterator requires serial, all, stop policy")
    for path in [
        *(item.destination for item in search.inputs if not item.glob),
        *search.final_files,
    ]:
        if path.parts and path.parts[0].startswith("eval-"):
            raise ValueError("Iterator paths cannot occupy generated evaluation directories")
    for step in steps.values():
        if isinstance(step, Task) and step.share_with is not None:
            raise ValueError("Iterator bodies do not support share_with")
        if isinstance(step, Workflow) and (step.database or step.result_store):
            raise ValueError("Iterator body cannot configure a database or result store")
        if isinstance(step, Task) and (step.result or step.restart):
            raise ValueError("Iterator body does not support result or restart tasks")
    if any(isinstance(step, Task) and step.archive_from for step in steps.values()):
        raise ValueError("Iterator body does not support archive_from tasks")
    _disjoint(
        [
            Path("solution.json"),
            *search.final_files,
            *(i.destination for i in search.inputs if not i.glob),
        ]
    )
    for destination, item in search.final_files.items():
        if item.producer is None or item.glob or item.source_template or item.mode != "copy":
            raise ValueError(f"{destination}: final file requires a body producer and copy mode")
        if item.destination != Path(item.source.name) or any(
            option is not None for option in (item.owner, item.group, item.permissions)
        ):
            raise ValueError(
                "Use the final_files key as destination and select only producer and source"
            )
        origin = steps.get(item.producer)
        if origin is None or not any(
            output.path == item.source and output.kind == "file" for output in origin.outputs
        ):
            raise ValueError(f"{destination}: final file must select a declared body file output")
    ref = search.observation
    producer = steps.get(ref.producer)
    if producer is None or not any(
        output.path == ref.source and output.kind == "file" for output in producer.outputs
    ):
        raise ValueError(
            f"{ref.producer}: observation must reference a declared file output {ref.source}"
        )


def candidate_payload(candidate: Candidate) -> bytes:
    """Freeze the versioned candidate bytes used by staging and the journal."""
    return json.dumps(
        {"version": 1, "parameters": candidate.parameters}, allow_nan=False, sort_keys=True
    ).encode()


def stage_candidate(search: Iterator, candidate: Candidate, directory: Path, step: Task) -> None:
    candidate = Candidate(id=candidate.id, parameters=candidate.parameters)
    strategy = search.strategy
    if candidate.id > search.max_evaluations:
        raise ValueError("Candidate exceeds max_evaluations")
    if candidate.parameters.keys() != {strategy.parameter} or not (
        strategy.lower <= candidate.parameters[strategy.parameter] <= strategy.upper
    ):
        raise ValueError("Candidate parameter is undeclared or outside its bounds")
    if step not in _body_steps(search.body).values():
        raise ValueError("Task is not in the iterator body")
    payload = candidate_payload(candidate)
    for item in step.inputs:
        if isinstance(item, IteratorInput):
            path = _within(directory, item.destination)
            path.parent.mkdir(parents=True, exist_ok=True)
            with path.open("xb") as stream:
                stream.write(payload)


def _unique(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    result = {}
    for key, value in pairs:
        if key in result:
            raise ValueError(f"Duplicate observation key {key!r}")
        result[key] = value
    return result


def read_measurements(ref: Observation, directory: Path, sha256: str) -> dict[str, float]:
    path = _within(directory, ref.source)
    if not path.is_file():
        raise ValueError("Expected a regular observation file")
    with path.open("rb") as stream:
        raw = stream.read(_MAX_BYTES + 1)
    if len(raw) > _MAX_BYTES:
        raise ValueError("Observation exceeds 1 MiB")
    if hashlib.sha256(raw).hexdigest() != sha256:
        raise ValueError("Observation hash differs from verified output")
    try:
        data = json.loads(raw.decode("utf-8"), object_pairs_hook=_unique)
    except RecursionError as exc:
        raise ValueError("Observation nesting exceeds limit") from exc
    if (
        not isinstance(data, dict)
        or data.keys() != {"version", "measurements"}
        or type(data["version"]) is not int
        or data["version"] != 1
        or not isinstance(values := data["measurements"], dict)
        or ref.measurement not in values
    ):
        raise ValueError(f"Expected version 1 measurements including {ref.measurement!r}")
    for key, value in values.items():
        if not key.strip() or type(value) not in (int, float) or not -math.inf < value < math.inf:
            raise ValueError("Expected named finite numeric measurements")
        try:
            float(value)
        except OverflowError as exc:
            raise ValueError("Measurement exceeds floating point range") from exc
    return {key: float(value) for key, value in values.items()}


def read_observation(ref: Observation, directory: Path, sha256: str) -> float:
    return read_measurements(ref, directory, sha256)[ref.measurement]


def producer_address(parent: str, search: Iterator, candidate: Candidate, producer: str) -> str:
    """Resolve a body-relative producer for one numbered evaluation."""
    if producer not in _body_steps(search.body):
        raise ValueError(f"Unknown iterator body producer {producer!r}")
    if not 1 <= candidate.id <= search.max_evaluations:
        raise ValueError("Candidate exceeds max_evaluations")
    base = f"{parent}/eval-{candidate.id:06d}"
    return (
        base
        if producer == "."
        or (isinstance(search.body, Task) and producer == search.body.address_key)
        else f"{base}/{producer}"
    )


def preview(parent: str, search: Iterator, root: Workflow) -> dict[str, Any]:
    """Use one real placement to report inherited settings under template addresses."""
    first = search.ask(SearchState())
    placed = expand(parent, search, first, root)
    prefix = next(iter(placed)) + "/"
    schedulers = {}
    for address, step in placed.items():
        if isinstance(step, Task):
            assert step.scheduler
            name = (
                search.body.address_key
                if isinstance(search.body, Task)
                else address.removeprefix(prefix)
            )
            schedulers[name] = step.scheduler.model_dump(mode="json")
    return {
        **search.model_dump(
            mode="json",
            include={
                "body",
                "strategy",
                "max_evaluations",
                "observation",
                "final_files",
                "outputs",
            },
        ),
        "task_schedulers": schedulers,
        "first_candidate": first.model_dump(mode="json"),
        "future_candidates": None,
        "max_task_executions": len(schedulers) * search.max_evaluations,
    }


def expand(
    parent: str, search: Iterator, candidate: Candidate, root: Workflow
) -> dict[str, Task | Workflow]:
    """Create only this evaluation's resolved, body-relative occurrences."""
    validate_body(search)
    if not 1 <= candidate.id <= search.max_evaluations:
        raise ValueError("Candidate exceeds max_evaluations")
    if candidate.parameters.keys() != {search.strategy.parameter} or not (
        search.strategy.lower
        <= candidate.parameters[search.strategy.parameter]
        <= search.strategy.upper
    ):
        raise ValueError("Candidate parameter is undeclared or outside bounds")
    if search.path is None or search.scheduler is None:
        raise ValueError("Iterator must be resolved before expansion")
    name = f"eval-{candidate.id:06d}"
    result: dict[str, Task | Workflow] = {}

    def place(
        node: Task | Workflow, address: str, directory: Path, inherited: Scheduler
    ) -> Task | Workflow:
        scheduler = node.scheduler or inherited
        inputs = [
            item.model_copy(
                update={"producer": producer_address(parent, search, candidate, item.producer)}
            )
            if isinstance(item, Input) and item.producer is not None
            else item
            for item in node.inputs
        ]
        updates: dict[str, Any] = {
            "key": address.rsplit("/", 1)[-1],
            "path": directory,
            "scheduler": scheduler,
            "inputs": inputs,
        }
        if isinstance(node, Task) and node.retry and node.retry.inputs:
            retry_inputs = [
                item.model_copy(
                    update={"producer": producer_address(parent, search, candidate, item.producer)}
                )
                if isinstance(item, Input) and item.producer is not None
                else item
                for item in node.retry.inputs
            ]
            updates["retry"] = node.retry.model_copy(update={"inputs": retry_inputs})
        copy = node.model_copy(deep=True, update=updates)
        if isinstance(copy, Task):
            copy.timeout_seconds()
            if copy.retry:
                from .models import retry_task

                retry_task(copy, copy.retry)
        result[address] = copy
        if isinstance(copy, Workflow):
            copy.tasks[:] = [
                place(
                    child,
                    f"{address}/{child.address_key}",
                    directory / (child.path or child.address_key),
                    scheduler,
                )
                for child in node.children
            ]
        return copy

    place(search.body, f"{parent}/{name}", search.path / name, search.scheduler)
    if len(result) > MAX_STEPS or max(len(a.split("/")) for a in result) > MAX_DEPTH:
        raise ValueError("Iterator expansion exceeds workflow limits")
    _check_dependencies(result)
    return result


def publish_solution(
    search: Iterator,
    workspace: Path,
    steps: dict[str, Task | Workflow],
    current: dict[str, dict[str, Any]],
    solution: dict[str, Any],
) -> None:
    """Publish the selected result without replacing any existing parent artifact."""
    if type(solution.get("version")) is not int or solution["version"] != 1:
        raise ValueError("Invalid solution version")
    parent = solution["parent"]
    if not isinstance(parent, str) or not parent:
        raise ValueError("Invalid iterator parent")
    evaluation = solution["evaluation"]
    if type(evaluation) is not int or not 1 <= evaluation <= search.max_evaluations:
        raise ValueError("Invalid selected evaluation")
    candidate = Candidate(id=evaluation, parameters=solution["parameters"])
    if candidate.parameters.keys() != {search.strategy.parameter} or not (
        search.strategy.lower
        <= candidate.parameters[search.strategy.parameter]
        <= search.strategy.upper
    ):
        raise ValueError("Invalid selected parameters")
    if not isinstance(solution.get("measurements"), dict) or any(
        not isinstance(v, (int, float)) or isinstance(v, bool) or not math.isfinite(v)
        for v in solution["measurements"].values()
    ):
        raise ValueError("Invalid selected measurements")
    expected_producer = producer_address(parent, search, candidate, search.observation.producer)
    if solution["producer"] != expected_producer:
        raise ValueError("Selected observation producer does not match evaluation")
    if current[expected_producer]["state"] != "succeeded" or (
        solution["attempt"] != current[expected_producer]["attempt"]
    ):
        raise ValueError("Selected producer attempt is not successful")
    if search.path is None:
        raise ValueError("Iterator must be resolved")
    observation_step = steps[expected_producer]
    if observation_step.path is None:
        raise ValueError("Selected observation producer is unresolved")
    recorded_outputs = json.loads(current[expected_producer]["outputs"])
    observed = read_measurements(
        search.observation,
        _within(workspace, observation_step.path),
        recorded_outputs[str(search.observation.source)],
    )
    if observed != solution["measurements"]:
        raise ValueError("Selected measurements differ from verified observation")
    parent_dir = _within(workspace, search.path)
    parent_dir.mkdir(parents=True, exist_ok=True)
    payload = json.dumps(solution, sort_keys=True, allow_nan=False, separators=(",", ":")).encode()

    def publish_bytes(destination: Path, data: bytes | Path, expected: str) -> None:
        destination.parent.mkdir(parents=True, exist_ok=True)
        if destination.exists():
            if _fingerprint(destination) != expected:
                raise ValueError(f"Conflicting existing solution file: {destination}")
            return
        fd, temporary = tempfile.mkstemp(prefix=".iterator-", dir=destination.parent)
        try:
            with os.fdopen(fd, "wb") as stream:
                if isinstance(data, Path):
                    with data.open("rb") as source_stream:
                        shutil.copyfileobj(source_stream, stream, length=1024 * 1024)
                else:
                    stream.write(data)
            if _fingerprint(Path(temporary)) != expected:
                raise ValueError("Selected file changed during publication")
            try:
                os.link(temporary, destination)
            except FileExistsError:
                if _fingerprint(destination) != expected:
                    raise ValueError(f"Conflicting existing solution file: {destination}") from None
        finally:
            Path(temporary).unlink(missing_ok=True)

    for destination, item in search.final_files.items():
        assert item.producer is not None
        address = producer_address(parent, search, candidate, item.producer)
        row = current[address]
        if row["state"] != "succeeded":
            raise ValueError(f"Selected final file producer did not succeed: {address}")
        expected = json.loads(row["outputs"])[str(item.source)]
        if expected.startswith("directory:"):
            raise ValueError("Final file must be regular")
        source_step = steps[address]
        if source_step.path is None:
            raise ValueError("Selected final file producer is unresolved")
        source = _within(workspace, source_step.path / item.source)
        if not stat.S_ISREG(source.lstat().st_mode) or _fingerprint(source) != expected:
            raise ValueError(f"Selected final file changed: {source}")
        publish_bytes(_within(parent_dir, destination), source, expected)
    publish_bytes(
        _within(parent_dir, Path("solution.json")),
        payload,
        hashlib.sha256(payload).hexdigest(),
    )
