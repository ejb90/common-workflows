"""Static parallel suites built from an external model catalogue."""

import shlex
from pathlib import Path
from typing import Any, Literal, Self

from pydantic import Field, PrivateAttr, StrictBool, field_validator, model_validator

from .discovery import DEFAULT_EXCLUDE, Model, discover_models, select_models
from .models import MAX_STEPS, Input, Task, Workflow, _check_dependencies, _definition


def _index(root: Workflow) -> dict[str, Task | Workflow]:
    """Index a template without assuming the scheduler of its eventual parent."""
    steps: dict[str, Task | Workflow] = {}

    def visit(step: Task | Workflow, prefix: str) -> None:
        address = prefix + step.address_key
        steps[address] = step
        for child in step.children:
            visit(child, address + "/")

    visit(root, "")
    return steps


def _bind(
    step: Task | Workflow, source: str, target: str, name: str | None = None, depth: int = 0
) -> None:
    """Rebase producer addresses on an independent copy of a template."""

    def rebase(item: Input) -> Input:
        if item.producer and item.producer.startswith(source + "/"):
            return item.model_copy(update={"producer": target + item.producer[len(source) :]})
        return item

    step.inputs[:] = [rebase(item) if isinstance(item, Input) else item for item in step.inputs]
    if isinstance(step, Task) and step.retry and step.retry.inputs:
        step.retry.inputs[:] = [
            rebase(item) if isinstance(item, Input) else item for item in step.retry.inputs
        ]
    if isinstance(step, Task) and step.archive_from and step.archive_from.startswith(source + "/"):
        # As with rebased inputs, this is a private copy of the template.
        object.__setattr__(step, "archive_from", target + step.archive_from[len(source) :])
    if isinstance(step, Task) and step.share_with and step.share_with.startswith(source + "/"):
        object.__setattr__(step, "share_with", target + step.share_with[len(source) :])
    if isinstance(step, Task) and step.archive_from is None and name is not None:
        # Trim one directory component per level from the task's absolute Bash PWD.
        exports = [
            f"export CW_MODEL_NAME={shlex.quote(name)}",
            'export CW_MODEL_INPUTS="${PWD%' + "/*" * depth + '}/inputs"',
        ]
        step.commands[:0] = exports
        if step.retry and step.retry.commands:
            step.retry.commands[:0] = exports
    paths = {child.address_key: child.path or Path(child.address_key) for child in step.children}
    for child in step.children:
        key = (
            child.share_with.rpartition("/")[2]
            if isinstance(child, Task) and child.share_with
            else child.address_key
        )
        levels = len(paths.get(key, Path(key)).parts)
        _bind(child, source, target, name, depth + levels)


class Suite(Workflow):
    """Repeat a workflow for selected models, sharing the normal run lifecycle."""

    workflow: Workflow = Field(exclude=True)
    directories: list[Path] = Field(min_length=1, exclude=True)
    max_depth: int | None = Field(default=5, ge=0, strict=True, exclude=True)
    exclude: list[str] = Field(default_factory=lambda: list(DEFAULT_EXCLUDE), exclude=True)
    follow_symlinks: StrictBool = Field(default=False, exclude=True)
    names: list[str] = Field(default_factory=list, exclude=True)
    keywords: list[str] = Field(default_factory=list, exclude=True)
    keyword_logic: Literal["and", "or"] = Field(default="and", exclude=True)
    filter_logic: Literal["and", "or"] = Field(default="and", exclude=True)
    mode: Literal["serial", "parallel"] = "parallel"
    failure: Literal["stop", "continue"] = "continue"
    tasks: list[Task | Workflow] = Field(default_factory=list)
    _selection: dict[str, Any] = PrivateAttr(default_factory=dict)
    _building: bool = PrivateAttr(default=False)

    @field_validator("directories")
    @classmethod
    def _absolute(cls, paths: list[Path]) -> list[Path]:
        return [path.absolute() for path in paths]

    @field_validator("tasks")
    @classmethod
    def _generated(cls, tasks: list[Task | Workflow]) -> list[Task | Workflow]:
        raise ValueError("Suite tasks are generated from its workflow")

    @model_validator(mode="after")
    def _configuration(self) -> Self:
        if self.mode != "parallel":
            raise ValueError("Suite mode must be parallel")
        if self.workflow.database is not None:
            raise ValueError("Configure the database on the root, not the model template")
        if any(not value.strip() for value in self.names + self.keywords):
            raise ValueError("Model names and keywords must be nonblank")
        return self

    def discover(self) -> list[Model]:
        """Find all models in search order without applying filters."""
        return discover_models(
            self.directories,
            max_depth=self.max_depth,
            exclude=self.exclude,
            follow_symlinks=self.follow_symlinks,
        )

    def select(self) -> list[Model]:
        """Discover and select models without altering a built suite."""
        return select_models(
            self.discover(),
            names=self.names,
            keywords=self.keywords,
            keyword_logic=self.keyword_logic,
            filter_logic=self.filter_logic,
        )

    def build(self) -> None:
        """Validate and publish all model workflows together, once."""
        if self._selection:
            return
        if self._building:
            raise ValueError("Recursive suite template")
        self._building = True
        try:
            self._expand()
        finally:
            self._building = False

    def _expand(self) -> None:
        nested: dict[str, Any] = {}
        spaces: dict[str, Any] = {}
        template = _definition(self.workflow, nested, spaces)
        count = len(_index(template))
        models = self.select()
        if len(models) * count + 1 > MAX_STEPS:
            raise ValueError(f"Suite exceeds workflow size {MAX_STEPS}")
        children = []
        for model in models:
            inputs = (
                [Input(source=model.directory, destination=Path("inputs"))]
                if model.inputs is None
                else [Input(source=model.directory / "model.yaml"), *model.inputs]
            )
            child = template.model_copy(
                deep=True,
                update={
                    "name": model.name,
                    "key": model.key,
                    "path": Path(model.key) / (template.path or Path()),
                    "inputs": [*template.inputs, *inputs],
                },
            )
            _bind(child, template.address_key, f"{self.address_key}/{model.key}", model.name)
            children.append(child)
        candidate = Workflow.model_validate(
            {**self.model_dump(exclude={"tasks"}), "tasks": children}
        )
        candidate = _definition(candidate)
        _check_dependencies(_index(candidate), scope=self.address_key)
        # A shallow copy for a run-level database override shares the child list.
        # Keep its selection evidence shared with that same list.
        self._selection.update(
            {
                "directories": [str(path) for path in self.directories],
                "max_depth": self.max_depth,
                "exclude": list(self.exclude),
                "follow_symlinks": self.follow_symlinks,
                "names": list(self.names),
                "keywords": list(self.keywords),
                "keyword_logic": self.keyword_logic,
                "filter_logic": self.filter_logic,
                "models": [
                    {
                        "name": m.name,
                        "key": m.key,
                        "directory": str(m.directory),
                        "digest": m.digest,
                    }
                    for m in models
                ],
                "template_suites": nested,
                **({"template_parameter_spaces": spaces} if spaces else {}),
            }
        )
        self.tasks[:] = candidate.tasks

    def _place(self, occurrence: Workflow, address: str) -> None:
        if address != self.address_key:
            for child in occurrence.children:
                _bind(child, self.address_key, address)
