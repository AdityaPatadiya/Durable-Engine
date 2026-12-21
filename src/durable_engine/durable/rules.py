"""Small typed rule and binding language. No Python/JavaScript expression evaluation."""

from __future__ import annotations

import json
import re
from decimal import Decimal, InvalidOperation
from typing import Any, Literal

from pydantic import BaseModel, ConfigDict, Field, model_validator

MISSING = object()


def lookup(context: Any, path: str, default: Any = MISSING) -> Any:
    value = context
    for part in path.split(".") if path else []:
        if isinstance(value, dict) and part in value:
            value = value[part]
        elif isinstance(value, list) and part.isdigit() and int(part) < len(value):
            value = value[int(part)]
        elif default is not MISSING:
            return default
        else:
            raise ValueError(f"Missing value: {path}")
    return value


def assign(data: dict[str, Any], path: str, value: Any) -> None:
    parts = path.split(".")
    if not all(re.fullmatch(r"[A-Za-z_][A-Za-z0-9_-]*", part) for part in parts):
        raise ValueError("Field paths must contain named object fields")
    target = data
    for part in parts[:-1]:
        if part not in target:
            target[part] = {}
        if not isinstance(target[part], dict):
            raise ValueError(f"Cannot write through a scalar: {path}")
        target = target[part]
    target[parts[-1]] = value


class Condition(BaseModel):
    model_config = ConfigDict(extra="forbid", populate_by_name=True)
    path: str = Field(default="", max_length=300)
    op: Literal["eq", "ne", "gt", "gte", "lt", "lte", "in", "contains", "exists"] = "eq"
    value: Any = None
    all_of: list[Condition] = Field(default_factory=list, alias="all", max_length=20)
    any_of: list[Condition] = Field(default_factory=list, alias="any", max_length=20)

    @model_validator(mode="after")
    def bounded(self) -> Condition:
        if sum(bool(item) for item in (self.path, self.all_of, self.any_of)) != 1:
            raise ValueError("A rule needs exactly one field path, all group, or any group")
        stack = [(self, 0)]
        total = 0
        while stack:
            item, depth = stack.pop()
            total += 1
            if depth > 8 or total > 100:
                raise ValueError("Rule nesting/size limit exceeded")
            stack.extend((child, depth + 1) for child in item.all_of + item.any_of)
        return self

    def matches(self, context: dict[str, Any]) -> bool:
        if self.all_of:
            return all(item.matches(context) for item in self.all_of)
        if self.any_of:
            return any(item.matches(context) for item in self.any_of)
        try:
            actual = lookup(context, self.path)
        except ValueError:
            return self.op == "exists" and self.value is False
        if self.op == "exists":
            return self.value is not False
        if self.op == "eq":
            return (
                type(actual) is type(self.value)
                and actual == self.value
                or (
                    isinstance(actual, (int, float))
                    and not isinstance(actual, bool)
                    and isinstance(self.value, (int, float))
                    and not isinstance(self.value, bool)
                    and actual == self.value
                )
            )
        if self.op == "ne":
            return not self.model_copy(update={"op": "eq"}).matches(context)
        if self.op in {"gt", "gte", "lt", "lte"}:
            if isinstance(actual, bool) or isinstance(self.value, bool):
                return False
            try:
                left, right = Decimal(str(actual)), Decimal(str(self.value))
                if not left.is_finite() or not right.is_finite():
                    return False
                return {
                    "gt": left > right,
                    "gte": left >= right,
                    "lt": left < right,
                    "lte": left <= right,
                }[self.op]
            except (InvalidOperation, ValueError):
                return False
        if self.op == "in":
            return isinstance(self.value, list) and actual in self.value
        if self.op == "contains":
            try:
                return isinstance(actual, (str, list, dict)) and self.value in actual
            except TypeError:
                return False
        return False


REFERENCE = re.compile(r"\{\{\s*([A-Za-z0-9_.-]+)\s*\}\}")


def bind(value: Any, context: dict[str, Any], depth: int = 0) -> Any:
    if depth > 32:
        raise ValueError("Input binding nesting is too deep")
    if isinstance(value, dict):
        return {key: bind(item, context, depth + 1) for key, item in value.items()}
    if isinstance(value, list):
        return [bind(item, context, depth + 1) for item in value]
    if not isinstance(value, str):
        return value
    complete = REFERENCE.fullmatch(value)
    if complete:
        return lookup(context, complete.group(1))
    return REFERENCE.sub(lambda match: str(lookup(context, match.group(1))), value)


def bounded_json(value: Any, maximum: int = 1024 * 1024) -> str:
    result = json.dumps(
        value, ensure_ascii=False, sort_keys=True, separators=(",", ":"), allow_nan=False
    )
    if len(result.encode()) > maximum:
        raise ValueError(f"JSON exceeds the {maximum}-byte limit")
    return result
