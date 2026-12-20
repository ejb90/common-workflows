"""Parse visualisation predicates once, before examining saved rows."""

import json
import re
from collections.abc import Callable, Mapping

COLUMNS = ("address", "name", "state", "exit", "attempt", "job_id", "scheduler_state", "detail")
type Predicate = Callable[[Mapping[str, str | None]], bool]

_TOKEN = re.compile(r'"(?:[^"\\]|\\.)*"|!=|[()=]|[^\s()!="\']+')


def compile_filter(expression: str) -> Predicate:
    """Parse OR over AND over NOT. Missing fields fail every comparison."""
    tokens = []
    pos = 0
    while pos < len(expression):
        if expression[pos].isspace():
            pos += 1
            continue
        match = _TOKEN.match(expression, pos)
        if not match:
            raise ValueError(f"Invalid filter at character {pos + 1}")
        tokens.append(match.group())
        pos = match.end()

    index = 0

    def accept(keyword: str) -> bool:
        nonlocal index
        if index < len(tokens) and tokens[index].lower() == keyword:
            index += 1
            return True
        return False

    def take(expected: str) -> str:
        nonlocal index
        if index == len(tokens):
            raise ValueError(f"Expected {expected} at end of filter")
        index += 1
        return tokens[index - 1]

    def disjunction(depth: int) -> Predicate:
        terms = [conjunction(depth)]
        while accept("or"):
            terms.append(conjunction(depth))
        return lambda row: any(term(row) for term in terms)

    def conjunction(depth: int) -> Predicate:
        terms = [factor(depth)]
        while accept("and"):
            terms.append(factor(depth))
        return lambda row: all(term(row) for term in terms)

    def factor(depth: int) -> Predicate:
        if depth > 64:
            raise ValueError("Filter nesting exceeds 64 levels")
        if accept("not"):
            inner = factor(depth + 1)
            return lambda row: not inner(row)
        if accept("("):
            group = disjunction(depth + 1)
            if not accept(")"):
                raise ValueError("Expected ')' in filter")
            return group

        column = take("column")
        if column not in COLUMNS:
            raise ValueError(f"Unknown filter column {column!r}. Choose from {', '.join(COLUMNS)}")
        operator = take("operator").lower()
        if operator not in ("=", "!=", "contains", "excludes"):
            raise ValueError(f"Invalid filter operator {operator!r}")
        value = take("value")
        if value in ("(", ")", "=", "!="):
            raise ValueError(f"Expected filter value, got {value!r}")
        if value.startswith('"'):
            value = json.loads(value)

        def compare(row: Mapping[str, str | None]) -> bool:
            field = row.get(column)
            if field is None:
                return False
            if operator == "=":
                return field == value
            if operator == "!=":
                return field != value
            if operator == "contains":
                return value in field
            return value not in field

        return compare

    predicate = disjunction(0)
    if index != len(tokens):
        raise ValueError(f"Unexpected filter token {tokens[index]!r}")
    return predicate
