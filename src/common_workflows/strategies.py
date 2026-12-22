"""Pure, serialisable decisions for scalar iterator searches."""

from __future__ import annotations

import math
from typing import Annotated, Literal

from pydantic import BaseModel, ConfigDict, Field, FiniteFloat, field_validator, model_validator


class _Spec(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)

    @field_validator("lower", "upper", "target", "atol", mode="before", check_fields=False)
    @classmethod
    def _no_bool(cls, value: object) -> object:
        if not isinstance(value, (int, float)) or isinstance(value, bool):
            raise ValueError("numeric values must be numbers")
        return value


class Bisection(_Spec):
    """Find a continuous scalar response equal to ``target`` within ``atol``."""

    method: Literal["bisection"] = "bisection"
    parameter: str = Field(min_length=1)
    lower: FiniteFloat
    upper: FiniteFloat
    target: FiniteFloat
    atol: FiniteFloat = Field(gt=0)

    @model_validator(mode="after")
    def _bounds(self) -> Bisection:
        if not self.parameter.strip():
            raise ValueError("parameter must not be blank")
        if self.lower >= self.upper:
            raise ValueError("lower must be less than upper")
        return self


class GoldenSection(_Spec):
    """Minimise a unimodal scalar response over a finite interval."""

    method: Literal["golden_section"] = "golden_section"
    parameter: str = Field(min_length=1)
    lower: FiniteFloat
    upper: FiniteFloat
    atol: FiniteFloat = Field(gt=0)

    @model_validator(mode="after")
    def _bounds(self) -> GoldenSection:
        if not self.parameter.strip():
            raise ValueError("parameter must not be blank")
        if self.lower >= self.upper:
            raise ValueError("lower must be less than upper")
        return self


type Strategy = Annotated[Bisection | GoldenSection, Field(discriminator="method")]


class Candidate(_Spec):
    id: int = Field(strict=True, gt=0)
    parameters: dict[str, FiniteFloat] = Field(min_length=1)

    @field_validator("parameters", mode="before")
    @classmethod
    def _numeric_parameters(cls, value: object) -> object:
        if isinstance(value, dict) and any(
            not isinstance(v, (int, float)) or isinstance(v, bool) for v in value.values()
        ):
            raise ValueError("parameters must be numeric")
        return value


class Sample(_Spec):
    candidate: Candidate
    value: FiniteFloat

    @field_validator("value", mode="before")
    @classmethod
    def _numeric_value(cls, value: object) -> object:
        if not isinstance(value, (int, float)) or isinstance(value, bool):
            raise ValueError("measurement must be numeric")
        return value


class SearchState(_Spec):
    """One versioned decision journal; IDs in interval and interior name samples."""

    version: Literal[1] = 1
    strategy: Strategy | None = None
    status: Literal["running", "converged", "failed"] = "running"
    reason: str | None = None
    best: Sample | None = None
    history: tuple[Sample, ...] = ()
    interval: tuple[int, int] | None = None
    interior: tuple[int, int] | None = None

    @model_validator(mode="after")
    def _consistent(self) -> SearchState:
        if bool(self.history) != (self.strategy is not None):
            raise ValueError("Search history must identify its strategy")
        if any(sample.candidate.id != index for index, sample in enumerate(self.history, 1)):
            raise ValueError("history IDs must be consecutive from one")
        if self.best is not None and self.best not in self.history:
            raise ValueError("best must be a historical sample")
        if self.status == "running" and self.reason is not None:
            raise ValueError("a running search cannot have a terminal reason")
        if self.status != "running" and self.reason is None:
            raise ValueError("a terminal search needs a reason")
        for pair in (self.interval, self.interior):
            if pair is not None and any(index < 0 or index > len(self.history) for index in pair):
                raise ValueError("state references a missing sample")
        return self


def _point(state: SearchState, index: int, parameter: str) -> float:
    if not 1 <= index <= len(state.history):
        raise ValueError("state references a missing sample")
    parameters = state.history[index - 1].candidate.parameters
    if set(parameters) != {parameter}:
        raise ValueError("historical candidate parameters do not match strategy")
    return float(parameters[parameter])


def _golden_point(strategy: GoldenSection, state: SearchState) -> float:
    assert state.interval is not None and state.interior is not None
    low = _point(state, state.interval[0], strategy.parameter)
    high = _point(state, state.interval[1], strategy.parameter)
    fraction = (math.sqrt(5) - 1) / 2
    if state.interior[0] == 0:
        value = (1 - fraction) * high + fraction * low
        right = _point(state, state.interior[1], strategy.parameter) if state.interior[1] else high
        if not low < value < right:
            raise ValueError("no representable golden-section point remains")
    else:
        value = (1 - fraction) * low + fraction * high
        left = _point(state, state.interior[0], strategy.parameter)
        if not left < value < high:
            raise ValueError("no representable golden-section point remains")
    return value


def ask(strategy: Bisection | GoldenSection, state: SearchState) -> Candidate:
    """Return the sole next candidate without mutating the journal."""
    if state.status != "running":
        raise ValueError("search is not running")
    if state.strategy is not None and strategy != state.strategy:
        raise ValueError("Search state belongs to a different strategy")
    count = len(state.history)
    for sample in state.history:
        point = _point(state, sample.candidate.id, strategy.parameter)
        if not strategy.lower <= point <= strategy.upper:
            raise ValueError("historical candidate is outside strategy bounds")
    if count == 0:
        value = strategy.lower
    elif count == 1:
        value = strategy.upper
    elif isinstance(strategy, Bisection):
        if state.interval is None:
            raise ValueError("missing bisection bracket")
        lower = _point(state, state.interval[0], strategy.parameter)
        upper = _point(state, state.interval[1], strategy.parameter)
        value = (lower / 2 + upper / 2) if lower < 0 < upper else lower + (upper - lower) / 2
        if not lower < value < upper:
            raise ValueError("no representable bisection midpoint remains")
    else:
        if state.interval is None or state.interior is None:
            raise ValueError("missing golden-section interval")
        value = _golden_point(strategy, state)
    if not math.isfinite(value):
        raise ValueError("candidate is not finite")
    return Candidate(id=count + 1, parameters={strategy.parameter: value})


def _best(strategy: Bisection | GoldenSection, history: tuple[Sample, ...]) -> Sample:
    if isinstance(strategy, Bisection):
        return min(history, key=lambda sample: abs(sample.value - strategy.target))
    return min(history, key=lambda sample: sample.value)


def _finish(state: SearchState, status: Literal["converged", "failed"], reason: str) -> SearchState:
    return state.model_copy(update={"status": status, "reason": reason})


def tell(
    strategy: Bisection | GoldenSection,
    state: SearchState,
    candidate: Candidate,
    value: float,
    max_evaluations: int,
) -> SearchState:
    """Validate a measurement and advance the immutable decision journal."""
    if type(max_evaluations) is not int or max_evaluations <= 0:
        raise ValueError("max_evaluations must be a positive integer")
    expected = ask(strategy, state)
    if candidate != expected:
        raise ValueError("candidate ID or parameters do not match the pending decision")
    if candidate.id > max_evaluations:
        raise ValueError("candidate exceeds max_evaluations")
    sample = Sample(candidate=expected, value=value)
    value = sample.value
    history = (*state.history, sample)
    updated = state.model_copy(
        update={"strategy": strategy, "history": history, "best": _best(strategy, history)}
    )
    if isinstance(strategy, Bisection):
        if abs(value - strategy.target) <= strategy.atol:
            return _finish(updated, "converged", "tolerance")
        if len(history) == 2:
            first = history[0].value - strategy.target
            second = value - strategy.target
            if (first > 0) == (second > 0):
                return _finish(updated, "failed", "invalid_bracket")
            updated = updated.model_copy(update={"interval": (1, 2)})
        elif len(history) > 2:
            assert state.interval is not None
            left, right = state.interval
            first = history[left - 1].value - strategy.target
            residual = value - strategy.target
            updated = updated.model_copy(
                update={
                    "interval": (candidate.id, right)
                    if (first > 0) == (residual > 0)
                    else (left, candidate.id)
                }
            )
    else:
        if len(history) == 2:
            updated = updated.model_copy(update={"interval": (1, 2), "interior": (0, 0)})
        elif len(history) > 2:
            assert state.interval is not None and state.interior is not None
            left, right = state.interior
            interior = (candidate.id, right) if left == 0 else (left, candidate.id)
            updated = updated.model_copy(update={"interior": interior})
            if interior[0] and interior[1]:
                first = history[interior[0] - 1].value
                second = history[interior[1] - 1].value
                if first <= second:
                    updated = updated.model_copy(
                        update={
                            "interval": (state.interval[0], interior[1]),
                            "interior": (0, interior[0]),
                        }
                    )
                else:
                    updated = updated.model_copy(
                        update={
                            "interval": (interior[0], state.interval[1]),
                            "interior": (interior[1], 0),
                        }
                    )
        if updated.interval is not None:
            low = _point(updated, updated.interval[0], strategy.parameter)
            high = _point(updated, updated.interval[1], strategy.parameter)
            if high - low <= strategy.atol:
                return _finish(updated, "converged", "interval_tolerance")
    if len(history) >= max_evaluations:
        return _finish(updated, "failed", "exhausted")
    try:
        ask(strategy, updated)
    except ValueError:
        return _finish(updated, "failed", "precision_limit")
    return updated
