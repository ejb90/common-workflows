"""Static Cartesian products of named parameter axes."""

from itertools import product
from math import prod
from pathlib import Path
from typing import Any, Literal, Self

from pydantic import Field, PrivateAttr, field_validator, model_validator

from .models import MAX_DEPTH, MAX_STEPS, Task, Workflow, _check_dependencies
from .parametrisation import (
    Parametrisation,
    Scalar,
    _bind_fields,
    _check_axis_name,
    _check_target,
    _choice_environment,
    _choice_fields,
    _exports,
    _place_case,
    _validated_axis,
)
from .suite import _bind, _index


class ParameterSpace(Workflow):
    """Run one independent copy of a template per ordered parameter combination."""

    template: Task | Workflow = Field(exclude=True)
    axes: dict[str, Parametrisation] = Field(min_length=1, exclude=True)
    mode: Literal["serial", "parallel"] = "parallel"
    failure: Literal["stop", "continue"] = "continue"
    tasks: list[Task | Workflow] = Field(default_factory=list)
    _selection: dict[str, Any] = PrivateAttr(default_factory=dict)
    _axis_sources: dict[str, str] = PrivateAttr(default_factory=dict)
    _axis_directories: dict[str, Path] = PrivateAttr(default_factory=dict)

    @field_validator("tasks")
    @classmethod
    def _generated(cls, tasks: list[Task | Workflow]) -> list[Task | Workflow]:
        raise ValueError("ParameterSpace tasks are generated from its template")

    @model_validator(mode="after")
    def _configuration(self) -> Self:
        if isinstance(self.template, Workflow) and self.template.database is not None:
            raise ValueError("Configure the database on the root, not the parameter template")
        for name in self.axes:
            _check_axis_name(name)
        return self

    def _dimensions(self) -> str:
        return ", ".join(f"{name}={len(axis.values)}" for name, axis in self.axes.items())

    def _size(self) -> tuple[int, int]:
        """Count the expanded subtree and its levels without allocating combinations."""
        if not self.axes or any(not axis.values for axis in self.axes.values()):
            raise ValueError("ParameterSpace requires at least one axis and a choice per axis")
        combinations = prod(len(axis.values) for axis in self.axes.values())
        count = 0
        levels = 1
        pending = [(self.template, 2)]
        while pending:
            step, depth = pending.pop()
            if type(step) not in (Task, Workflow):
                raise ValueError("ParameterSpace templates require ordinary Tasks and Workflows")
            count += 1
            levels = max(levels, depth)
            if depth > MAX_DEPTH or count * combinations + 1 > MAX_STEPS:
                raise ValueError(
                    f"ParameterSpace ({self._dimensions()}) exceeds workflow depth budget "
                    f"{MAX_DEPTH} or size budget {MAX_STEPS}"
                )
            pending.extend((child, depth + 1) for child in step.children)
        return count * combinations + 1, levels

    def _bindings(self, axes: dict[str, Parametrisation]) -> dict[str, dict[str, tuple[str, str]]]:
        steps = (
            _index(self.template)
            if isinstance(self.template, Workflow)
            else {self.template.address_key: self.template}
        )
        bindings: dict[str, dict[str, tuple[str, str]]] = {}
        owners: dict[str, str] = {}
        for name, axis in axes.items():
            _check_axis_name(name)
            for choice in axis.values:
                for variable in _choice_environment(name, choice):
                    if owners.setdefault(variable, name) != name:
                        raise ValueError(f"parameter environment name collision for {variable!r}")
            for target, field in axis.bindings.items():
                relative, colon, attribute = target.partition(":")
                address = self.template.address_key
                if colon:
                    address += f"/{relative}"
                else:
                    attribute = relative
                if address not in steps:
                    raise ValueError(f"unknown parameter binding target {target!r}")
                _check_target(steps[address], attribute)
                writes = bindings.setdefault(address, {})
                if attribute in writes:
                    raise ValueError(f"conflicting parameter bindings for {target!r}")
                writes[attribute] = name, field
        return bindings

    def build(self) -> None:
        """Validate and publish all combinations together, once."""
        if self._selection:
            return
        self._size()
        axes = {name: _validated_axis(axis) for name, axis in self.axes.items()}
        bindings = self._bindings(axes)

        def expand(
            step: Task | Workflow,
            address: str,
            values: dict[str, dict[str, Scalar]],
            exports: list[str],
            *,
            key: str | None = None,
        ) -> Task | Workflow:
            writes = {}
            for target, (name, field) in bindings.get(address, {}).items():
                value = values[name][field]
                section, _, field_path = target.partition(".")
                index, _, attribute = field_path.partition(".")
                directory = self._axis_directories.get(name)
                if (
                    directory is not None
                    and section == "inputs"
                    and attribute == "source"
                    and step.inputs[int(index)].producer is None
                    and isinstance(value, str)
                ):
                    if not value.strip():
                        raise ValueError("input source cannot be empty")
                    value = str(directory / value)
                writes[target] = value
            fields = _bind_fields(step, writes)
            if key is not None:
                _place_case(fields, key)
            if isinstance(step, Task):
                if step.archive_from is None:
                    fields["commands"] = [*exports, *step.commands]
                return Task.model_validate(fields)
            fields["tasks"] = [
                expand(child, f"{address}/{child.address_key}", values, exports)
                for child in step.children
            ]
            return Workflow.model_validate(fields)

        children = []
        combinations = []
        source = self.template.address_key
        for index, choices in enumerate(product(*(axis.values for axis in axes.values())), start=1):
            key = f"case-{index}"
            selection = dict(zip(axes, choices, strict=True))
            values = {name: _choice_fields(choice) for name, choice in selection.items()}
            environment = {
                variable: value
                for name, choice in selection.items()
                for variable, value in _choice_environment(name, choice).items()
            }
            try:
                child = expand(self.template, source, values, _exports(environment), key=key)
            except ValueError as exc:
                raise ValueError(f"{self.address_key}/{key}: {exc}") from exc
            _bind(child, source, f"{self.address_key}/{key}")
            children.append(child)
            combinations.append({"key": key, "values": selection})

        candidate = Workflow.model_validate(
            {**self.model_dump(exclude={"tasks"}), "tasks": children}
        )
        _check_dependencies(_index(candidate), scope=self.address_key)
        self._selection.update({"axes": list(axes), "combinations": combinations})
        if self._axis_sources:
            self._selection["sources"] = self._axis_sources.copy()
        self.tasks[:] = candidate.tasks

    def _place(self, occurrence: Workflow, address: str) -> None:
        if [child.address_key for child in occurrence.children] != [
            row["key"] for row in self._selection["combinations"]
        ]:
            raise ValueError(f"{address}: generated children no longer match the parameter grid")
        if address != self.address_key:
            for child in occurrence.children:
                _bind(child, self.address_key, address)
