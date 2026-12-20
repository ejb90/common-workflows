"""Find model catalogues and select inputs for static suites."""

import hashlib
import os
from collections.abc import Iterator
from fnmatch import fnmatchcase
from pathlib import Path
from typing import Any

import yaml
from pydantic import BaseModel, ConfigDict

from .models import Input, Key

DEFAULT_EXCLUDE = (".git", ".venv", ".tox", ".nox", "__pycache__", "node_modules")


class Model(BaseModel):
    """A model definition with searchable metadata and resolved external inputs."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    name: Key
    directory: Path
    metadata: dict[str, Any]
    digest: str
    inputs: list[Input] | None = None

    @property
    def key(self) -> str:
        return self.name


def _inputs(directory: Path, raw: object) -> list[Input]:
    if not isinstance(raw, list):
        raise TypeError("model inputs must be a list")
    inputs = []
    for entry in raw:
        if not isinstance(entry, dict) or "producer" in entry:
            raise ValueError("model inputs must be external input mappings")
        source = entry.get("source")
        if not isinstance(source, str) or not source.strip():
            raise ValueError("expected a nonblank model input source")
        inputs.append(Input.model_validate({**entry, "source": directory / source}))
    return inputs


def _read_model(path: Path) -> Model:
    from .specification import _parse_yaml

    try:
        data = path.read_bytes()
        metadata = _parse_yaml(data.decode("utf-8"), path, bind_inputs=False)
        name = metadata.pop("name", None)
        if not isinstance(name, str) or not name.strip():
            raise ValueError("model name must be a nonblank string")
        return Model(
            name=name,
            directory=path.parent,
            metadata=metadata,
            digest=hashlib.sha256(data).hexdigest(),
            inputs=_inputs(path.parent, metadata["inputs"]) if "inputs" in metadata else None,
        )
    except (OSError, TypeError, ValueError, yaml.YAMLError, RecursionError, LookupError) as exc:
        raise ValueError(f"{path}: {exc}") from exc


def discover_models(
    directories: list[Path],
    *,
    max_depth: int | None = 5,
    exclude: list[str] | None = None,
    follow_symlinks: bool = False,
) -> list[Model]:
    """Search roots in order and descendants in lexical order, stopping at each model."""
    if max_depth is not None and (type(max_depth) is not int or max_depth < 0):
        raise ValueError("max_depth must be a nonnegative integer or None")
    patterns = DEFAULT_EXCLUDE if exclude is None else exclude
    pending = [(Path(root), 0) for root in reversed(directories)]
    visited: dict[tuple[int, int], int] = {}
    models = []
    while pending:
        directory, depth = pending.pop()
        if not follow_symlinks and directory.is_symlink():
            continue
        directory = directory.resolve(strict=True)
        info = directory.stat()
        identity = (info.st_dev, info.st_ino)
        # A shallower route to the same directory can expose additional descendants.
        previous = visited.get(identity)
        if previous is not None and (max_depth is None or previous <= depth):
            continue
        visited[identity] = depth
        definition = directory / "model.yaml"
        if definition.is_file():
            if previous is None:
                models.append(_read_model(definition))
            continue
        if depth == 0 and not directory.is_dir():
            raise ValueError(f"Expected a model search directory: {directory}")
        if depth == max_depth:
            continue
        with os.scandir(directory) as entries:
            children = sorted(
                Path(entry.path)
                for entry in entries
                if not any(fnmatchcase(entry.name, pattern) for pattern in patterns)
                and entry.is_dir(follow_symlinks=follow_symlinks)
            )
        pending.extend((child, depth + 1) for child in reversed(children))
    return models


def _terms(value: object) -> Iterator[str]:
    if isinstance(value, dict):
        for key, child in value.items():
            yield str(key).casefold()
            yield from _terms(child)
    elif isinstance(value, list):
        for child in value:
            yield from _terms(child)
    else:
        yield str(value).casefold()


def select_models(
    models: list[Model],
    *,
    names: list[str] | None = None,
    keywords: list[str] | None = None,
    keyword_logic: str = "and",
    filter_logic: str = "and",
) -> list[Model]:
    """Combine populated filter groups only, retaining discovery order."""
    if keyword_logic not in ("and", "or") or filter_logic not in ("and", "or"):
        raise ValueError("keyword_logic and filter_logic must be 'and' or 'or'")
    wanted = set(names or [])
    queries = [word.casefold() for word in keywords or []]
    if any(not word.strip() for word in (*wanted, *queries)):
        raise ValueError("model names and keywords cannot be blank")
    selected: dict[str, Model] = {}
    for model in models:
        groups = []
        if wanted:
            groups.append(model.name in wanted)
        if queries:
            terms = list(_terms(model.metadata))
            matches = (any(query in term for term in terms) for query in queries)
            groups.append(all(matches) if keyword_logic == "and" else any(matches))
        if groups and not (all(groups) if filter_logic == "and" else any(groups)):
            continue
        if model.name in selected:
            raise ValueError(
                f"Duplicate model name {model.name!r}: "
                f"{selected[model.name].directory} and {model.directory}"
            )
        selected[model.name] = model
    if not selected:
        raise ValueError("No models selected")
    return list(selected.values())
