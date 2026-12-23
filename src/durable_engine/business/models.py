"""Validated public contracts for the business automation workspace."""

from __future__ import annotations

import re
from typing import Any, Literal

from jsonschema import Draft202012Validator
from jsonschema.exceptions import SchemaError
from pydantic import BaseModel, ConfigDict, Field, model_validator

from durable_engine.durable.models import validate_http_url
from durable_engine.durable.rules import REFERENCE, Condition, bounded_json

SLUG = r"^[a-z][a-z0-9_-]{0,63}$"


class Operation(BaseModel):
    model_config = ConfigDict(extra="forbid")
    method: Literal["GET", "POST", "PUT", "PATCH", "DELETE"] = "POST"
    path: str = Field(default="/events", max_length=500)
    idempotency: Literal["none", "key"] = "none"

    @model_validator(mode="after")
    def relative_path(self) -> Operation:
        if not self.path.startswith("/") or self.path.startswith("//") or "://" in self.path:
            raise ValueError("Operation paths must be relative to the configured application")
        return self


class Connection(BaseModel):
    model_config = ConfigDict(extra="forbid")
    id: str = Field(pattern=SLUG)
    name: str = Field(min_length=1, max_length=100)
    kind: Literal["local", "http"] = "local"
    profile: Literal[
        "warehouse",
        "storefront",
        "ticketing",
        "logistics",
        "notifications",
        "accounts",
        "generic",
        "webhook",
        "github",
    ] = "generic"
    base_url: str = ""
    token_env: str = ""
    signing_secret_env: str = ""
    settings: dict[str, str] = Field(default_factory=dict, max_length=20)
    operations: dict[str, Operation] = Field(default_factory=dict, max_length=30)
    timeout_seconds: float = Field(default=5, gt=0, le=30)
    enabled: bool = True

    @model_validator(mode="after")
    def valid(self) -> Connection:
        if self.kind == "http":
            validate_http_url(self.base_url)
        for name in (self.token_env, self.signing_secret_env):
            if name and not re.fullmatch(r"[A-Z_][A-Z0-9_]*", name):
                raise ValueError("Secrets must be environment variable references")
        bounded_json(self.model_dump(mode="json"), 64 * 1024)
        return self


class EditableField(BaseModel):
    model_config = ConfigDict(extra="forbid")
    path: str = Field(pattern=r"^[A-Za-z_][A-Za-z0-9_.-]{0,99}$")
    label: str = Field(default="", max_length=100)
    type: Literal["string", "number", "integer", "boolean"] = "string"
    required: bool = False


class Step(BaseModel):
    model_config = ConfigDict(extra="forbid")
    id: str = Field(pattern=SLUG)
    name: str = Field(min_length=1, max_length=100)
    kind: Literal[
        "condition",
        "action",
        "approval",
        "document",
        "set",
        "publish",
        "fanout",
        "join",
        "wait",
        "callback",
        "transform",
        "subworkflow",
        "verification",
        "compensation",
        "trigger",
    ] = "action"
    depends_on: list[str] = Field(default_factory=list, max_length=64)
    when: Condition | None = None
    condition: Condition | None = None
    connection: str = ""
    operation: str = ""
    inputs: dict[str, Any] = Field(default_factory=dict)
    event_type: str = Field(default="", max_length=200)
    pipeline: str = Field(default="", max_length=64)
    workflow: str = Field(default="", max_length=64)
    profile: str = Field(default="invoice", pattern=SLUG)
    seconds: float = Field(default=60, gt=0, le=31536000)
    callback_actor: str = Field(default="", pattern=r"^([a-z][a-z0-9_-]{0,63})?$")
    schema_: dict[str, Any] = Field(default_factory=dict, alias="callback_schema")
    transforms: dict[
        str, Literal["string", "integer", "number", "boolean", "upper", "lower", "strip", "json"]
    ] = Field(default_factory=dict, max_length=100)
    compensate: str = ""
    on_failure: str = ""
    title: str = ""
    reviewer_role: Literal["manager", "operator"] = "manager"
    editable_fields: list[EditableField] = Field(default_factory=list, max_length=30)
    partner: str = "{{input.partner_id}}"
    po_number: str = "{{input.po_number}}"
    reference: str = Field(default="", max_length=500)
    position: dict[str, float] = Field(default_factory=dict, max_length=2)
    max_attempts: int = Field(default=3, ge=1, le=10)

    @model_validator(mode="after")
    def valid_step(self) -> Step:
        if self.kind == "condition" and self.condition is None:
            raise ValueError("Condition steps require a rule")
        if self.kind in {"action", "compensation"} and (not self.connection or not self.operation):
            raise ValueError("Action steps require an application and operation")
        if self.kind in {"publish", "fanout", "trigger"} and not self.event_type.strip():
            raise ValueError("Event type is required")
        if self.kind in {"trigger", "fanout"} and not re.fullmatch(SLUG, self.pipeline):
            raise ValueError("Select an event pipeline")
        if self.kind == "subworkflow" and not re.fullmatch(SLUG, self.workflow):
            raise ValueError("Select a child workflow")
        if self.kind == "join" and not self.depends_on:
            raise ValueError("Join requires dependencies")
        if self.kind == "callback":
            from durable_engine.business.verification import validate_schema

            validate_schema(self.schema_)
        if any(not -3000 <= value <= 5000 for value in self.position.values()):
            raise ValueError("Canvas position is outside its bounds")
        bounded_json(self.model_dump(mode="json"), 256 * 1024)
        return self


class Trigger(BaseModel):
    model_config = ConfigDict(extra="forbid")
    pipeline: str = Field(pattern=SLUG)
    event_types: list[str] = Field(min_length=1, max_length=30)
    when: Condition | None = None


class Workflow(BaseModel):
    model_config = ConfigDict(extra="forbid")
    id: str = Field(pattern=SLUG)
    name: str = Field(min_length=1, max_length=100)
    description: str = Field(default="", max_length=2000)
    category: str = Field(default="general", pattern=SLUG)
    case_key: str = "{{input.reference}}"
    case_title: str = "{{input.reference}}"
    partner_field: str = "partner_id"
    input_schema: dict[str, Any] = Field(default_factory=lambda: {"type": "object"})
    sample_input: dict[str, Any] = Field(default_factory=dict)
    trigger: Trigger | None = None
    steps: list[Step] = Field(min_length=1, max_length=64)
    enabled: bool = True

    @model_validator(mode="after")
    def dag(self) -> Workflow:
        try:
            Draft202012Validator.check_schema(self.input_schema)
        except SchemaError as exc:
            raise ValueError("Invalid workflow input schema: " + exc.message) from exc
        ids = {step.id for step in self.steps}
        if len(ids) != len(self.steps):
            raise ValueError("Step IDs must be unique")
        starts = [s for s in self.steps if s.kind == "trigger"]
        if len(starts) > 1 or (starts and (starts[0].depends_on or starts[0].when)):
            raise ValueError("Use one event trigger without dependencies")
        if starts:
            self.trigger = Trigger(pipeline=starts[0].pipeline, event_types=[starts[0].event_type])
        dependencies = {step.id: set(step.depends_on) for step in self.steps}
        for step in self.steps:
            if not set(step.depends_on) <= ids or step.id in step.depends_on:
                raise ValueError("Dependencies must reference other steps in this workflow")
        remaining = dict(dependencies)
        while remaining:
            ready = {key for key, parents in remaining.items() if not parents & remaining.keys()}
            if not ready:
                raise ValueError("Workflow contains a cycle")
            for key in ready:
                remaining.pop(key)
        for step in self.steps:
            ancestors: set[str] = set()
            todo = list(dependencies[step.id])
            while todo:
                parent = todo.pop()
                if parent not in ancestors:
                    ancestors.add(parent)
                    todo.extend(dependencies[parent])
            if step.kind == "compensation":
                if step.compensate not in ancestors or step.on_failure not in step.depends_on:
                    raise ValueError(
                        "Compensation needs a prior action and a direct failure dependency"
                    )
                protected = next(s for s in self.steps if s.id == step.compensate)
                if protected.kind != "action" or step.compensate == step.on_failure:
                    raise ValueError("Select a different completed action to compensate")
            if step.kind == "subworkflow" and step.workflow == self.id:
                raise ValueError("Cannot run this workflow as its own child")
            for match in REFERENCE.finditer(bounded_json(step.inputs)):
                parts = match.group(1).split(".")
                if parts[0] == "steps" and (len(parts) < 2 or parts[1] not in ancestors):
                    raise ValueError(f"{step.id} must depend on the step whose result it uses")
            for condition in (step.when, step.condition):
                if condition:
                    stack = [condition]
                    while stack:
                        item = stack.pop()
                        if (
                            item.path.startswith("steps.")
                            and item.path.split(".")[1] not in ancestors
                        ):
                            raise ValueError("Rules may use only dependency step results")
                        stack.extend(item.all_of + item.any_of)
        bounded_json(self.model_dump(mode="json"))
        return self


class SyncField(BaseModel):
    model_config = ConfigDict(extra="forbid")
    left: str = Field(pattern=r"^[A-Za-z_][A-Za-z0-9_.-]{0,99}$")
    right: str = Field(pattern=r"^[A-Za-z_][A-Za-z0-9_.-]{0,99}$")
    owner: Literal["left", "right", "manual"] = "left"


class SyncConfig(BaseModel):
    model_config = ConfigDict(extra="forbid")
    id: str = Field(pattern=SLUG)
    name: str = Field(min_length=1, max_length=100)
    left_connection: str = Field(pattern=SLUG)
    right_connection: str = Field(pattern=SLUG)
    left_collection: str = "inventory"
    right_collection: str = "products"
    left_key: str = "sku"
    right_key: str = "sku"
    fields: list[SyncField] = Field(min_length=1, max_length=30)
    interval_seconds: int = Field(default=0, ge=0, le=86400)
    enabled: bool = True

    @model_validator(mode="after")
    def valid(self) -> SyncConfig:
        if (
            self.left_connection == self.right_connection
            and self.left_collection == self.right_collection
        ):
            raise ValueError("Choose distinct application collections")
        if 0 < self.interval_seconds < 10:
            raise ValueError("Scheduled synchronization must be at least 10 seconds apart")
        for side in ("left", "right"):
            paths = [getattr(field, side) for field in self.fields]
            for index, path in enumerate(paths):
                if any(
                    path == other or path.startswith(other + ".") or other.startswith(path + ".")
                    for other in paths[index + 1 :]
                ):
                    raise ValueError("Synchronization field paths must not overlap")
        return self
