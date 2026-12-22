"""Load trusted Python definitions as unexpanded specification layers."""

import runpy
import sys
from contextlib import redirect_stdout
from pathlib import Path
from typing import Any

from .models import MAX_DEPTH, MAX_STEPS, Iterator, SlurmScheduler, Task, Workflow
from .parameter_space import ParameterSpace
from .suite import Suite


def _layer(root: Workflow) -> dict[str, Any]:
    # Snapshot dumps intentionally omit templates and axes. Retain these until
    # after overlays, even if the script has already called build().
    remaining = MAX_STEPS

    def encode(step: Task | Workflow, depth: int) -> dict[str, Any]:
        nonlocal remaining
        remaining -= 1
        if depth > MAX_DEPTH or remaining < 0:
            raise ValueError("Python workflow expansion limit exceeded")
        fields = step.model_dump(exclude={"tasks"}, exclude_none=True)
        for item, raw in zip(step.inputs, fields["inputs"], strict=True):
            if "destination" not in item.model_fields_set:
                raw.pop("destination", None)
        if (
            isinstance(step.scheduler, SlurmScheduler)
            and step.scheduler.requested_seconds is not None
        ):
            fields["scheduler"]["wallclock"] = step.scheduler.requested_seconds
        if isinstance(step, Iterator):
            fields["body"] = encode(step.body, depth + 1)
            return fields
        if isinstance(step, ParameterSpace):
            fields["template"] = encode(step.template, depth + 1)
            fields["axes"] = {key: axis.model_dump() for key, axis in step.axes.items()}
            return {"parameter_space": fields}
        if isinstance(step, Suite):
            fields["workflow"] = encode(step.workflow, depth + 1)
            for key in Suite.model_fields.keys() - Workflow.model_fields.keys() - {"workflow"}:
                fields[key] = getattr(step, key)
            return {"suite": fields}
        if isinstance(step, Workflow):
            fields["tasks"] = [encode(child, depth + 1) for child in step.tasks]
        return fields

    result = encode(root, 1)
    return result if isinstance(root, (ParameterSpace, Suite)) else {"workflow": result}


def python_layer(reference: str) -> tuple[Path, dict[str, Any]]:
    """Execute FILE once under a non-main name and read its exported workflow."""
    filename, _, name = reference.rpartition(":")
    if not filename or not name.isidentifier():
        raise ValueError("Expected --python FILE:OBJECT, for example study.py:workflow")
    path = Path(filename).resolve()
    if not path.is_file():
        raise ValueError(f"Python definition file not found: {path}")
    # Match script-local imports while keeping preview JSON on stdout.
    previous = sys.path[:]
    try:
        sys.path.insert(0, str(path.parent))
        with redirect_stdout(sys.stderr):
            namespace = runpy.run_path(str(path), run_name="__common_workflows__")
        workflow = namespace.get(name)
        if not isinstance(workflow, Workflow):
            raise TypeError(f"{name} must export a Workflow, Suite or ParameterSpace")
    except (Exception, SystemExit) as exc:
        raise ValueError(f"Could not load Python definition {path}: {exc}") from exc
    finally:
        sys.path[:] = previous
    return path, _layer(workflow)
