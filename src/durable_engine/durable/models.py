"""Versioned integration contracts. Secrets are referenced by environment name."""

from __future__ import annotations

import hashlib
import json
import re
from datetime import datetime
from typing import Any, Literal
from urllib.parse import urlsplit

from pydantic import AwareDatetime, BaseModel, ConfigDict, Field, field_validator, model_validator

from durable_engine.durable.rules import Condition


def canonical(value: Any) -> str:
    return json.dumps(
        value, sort_keys=True, separators=(",", ":"), ensure_ascii=False, allow_nan=False
    )


def digest(value: bytes | str) -> str:
    return hashlib.sha256(value.encode() if isinstance(value, str) else value).hexdigest()


class Event(BaseModel):
    """CloudEvents 1.0 structured JSON, restricted to JSON-object data."""

    model_config = ConfigDict(extra="forbid")
    specversion: Literal["1.0"] = "1.0"
    id: str = Field(min_length=1, max_length=200)
    source: str = Field(min_length=1, max_length=500)
    type: str = Field(min_length=1, max_length=200)
    subject: str = Field(default="", max_length=500)
    time: AwareDatetime | None = None
    datacontenttype: Literal["application/json"] = "application/json"
    data: dict[str, Any]
    traceparent: str | None = None

    @field_validator("source")
    @classmethod
    def source_reference(cls, value: str) -> str:
        if any(ord(char) <= 32 or ord(char) > 126 for char in value) or re.search(
            r'[<>"{}|\\^`]|%(?![0-9A-Fa-f]{2})', value
        ):
            raise ValueError(
                "source must be a URI-reference; percent-encode spaces and non-ASCII text"
            )
        urlsplit(value)
        return value

    @field_validator("traceparent")
    @classmethod
    def valid_trace(cls, value: str | None) -> str | None:
        if value is not None and not re.fullmatch(
            r"00-[0-9a-f]{32}-[0-9a-f]{16}-[0-9a-f]{2}", value
        ):
            raise ValueError("traceparent must be a W3C version-00 trace context")
        if value and (value.split("-")[1] == "0" * 32 or value.split("-")[2] == "0" * 16):
            raise ValueError("Trace and parent IDs must be nonzero")
        return value

    @model_validator(mode="after")
    def finite_json(self) -> Event:
        stack: list[tuple[Any, int]] = [(self.data, 0)]
        while stack:
            value, depth = stack.pop()
            if depth > 32:
                raise ValueError("Event data nesting must not exceed 32 levels")
            if isinstance(value, dict):
                stack.extend((item, depth + 1) for item in value.values())
            elif isinstance(value, list):
                stack.extend((item, depth + 1) for item in value)
        if len(canonical(self.model_dump(mode="json")).encode()) > 1024 * 1024:
            raise ValueError("An event must be at most 1 MiB")
        return self


class Destination(BaseModel):
    model_config = ConfigDict(extra="forbid")
    name: str = Field(pattern=r"^[a-z][a-z0-9_-]{0,63}$")
    kind: Literal["application", "mock", "http", "sqlite", "kafka", "grpc", "mq", "widecolumn"] = (
        "sqlite"
    )
    endpoint: str = Field(default="", max_length=2000)
    format: Literal["cloudevents", "raw", "json", "protobuf", "xml", "avro", "cql_map"] = (
        "cloudevents"
    )
    idempotency: Literal["none", "key", "receipt"] = "none"
    receipt_url: str = ""
    token_env: str = ""
    signing_secret_env: str = ""
    topic: str = ""
    rate_per_second: float = Field(default=100, gt=0, le=100000)
    concurrency: int = Field(default=4, ge=1, le=64)
    timeout_seconds: float = Field(default=5, gt=0, le=120)
    max_attempts: int = Field(default=4, ge=1, le=20)
    retry_base_seconds: float = Field(default=0.5, ge=0.01, le=300)
    ordered: bool = False
    mapping: dict[str, str] = Field(default_factory=dict, max_length=100)
    required_fields: list[str] = Field(default_factory=list, max_length=100)
    event_types: list[str] = Field(default_factory=list, max_length=100)
    when: Condition | None = None
    # Repeatable fault simulation: fail the first N attempts of EACH delivery.
    mock_error_rate: float = Field(default=0, ge=0, le=1)
    fail_first: int = Field(default=0, ge=0, le=20)
    mock_latency_ms: int = Field(default=10, ge=0, le=5000)
    grpc_service: str = "durable_engine.RecordService"
    grpc_method: str = "SendRecord"
    mq_type: Literal["kafka", "rabbitmq"] = "kafka"
    keyspace: str = ""
    table: str = "records"
    db_type: Literal["cassandra", "scylladb", "dynamodb"] = "cassandra"

    @model_validator(mode="after")
    def validate_connection(self) -> Destination:
        if self.endpoint:
            parsed = urlsplit(self.endpoint)
            if parsed.username or parsed.password:
                raise ValueError("Inline endpoint credentials are not supported")
        if self.kind == "http":
            validate_http_url(self.endpoint)
            if self.idempotency == "receipt":
                if "{delivery_id}" not in self.receipt_url:
                    raise ValueError("Receipt lookup URL must contain {delivery_id}")
                validate_http_url(self.receipt_url.replace("{delivery_id}", "example"))
        if self.kind in {"kafka", "grpc", "mq", "widecolumn"} and not self.endpoint:
            raise ValueError("A live connector requires an endpoint")
        if self.kind == "kafka" and not self.topic:
            raise ValueError("A Kafka destination requires a topic")
        if (
            self.kind not in {"http", "sqlite", "mock", "application"}
            and self.idempotency != "none"
        ):
            raise ValueError(
                "Receipt/key recovery is currently supported by HTTP and local receivers only"
            )
        if self.kind in {"mq", "widecolumn", "grpc", "kafka"} and (
            self.token_env or self.signing_secret_env
        ):
            raise ValueError("Secret headers are supported by HTTP destinations only")
        if self.kind == "widecolumn" and self.format not in {"json", "cql_map"}:
            raise ValueError("The database adapter requires json or cql_map format")
        if self.kind == "sqlite" and self.endpoint:
            raise ValueError("SQLite destinations use workspace-owned storage, not arbitrary paths")
        for variable in (self.token_env, self.signing_secret_env):
            if variable and not re.fullmatch(r"[A-Z_][A-Z0-9_]*", variable):
                raise ValueError("Secrets must be referenced by environment variable name")
        return self

    @property
    def safe_to_repeat(self) -> bool:
        return self.kind in {"mock", "sqlite"} or self.idempotency in {"key", "receipt"}


class Pipeline(BaseModel):
    model_config = ConfigDict(extra="forbid")
    id: str = Field(pattern=r"^[a-z][a-z0-9_-]{0,63}$")
    name: str = Field(min_length=1, max_length=100)
    description: str = Field(default="", max_length=1000)
    destinations: list[Destination] = Field(min_length=1, max_length=16)
    enabled: bool = True

    @model_validator(mode="after")
    def unique_names(self) -> Pipeline:
        names = [destination.name for destination in self.destinations]
        if len(names) != len(set(names)):
            raise ValueError("Destination names must be unique within a pipeline")
        return self


def validate_http_url(url: str) -> None:
    if any(ord(char) <= 32 for char in url):
        raise ValueError("HTTP URLs must not contain spaces or control characters")
    parsed = urlsplit(url)
    _ = parsed.port  # Validate the port, including its numeric range.
    if parsed.scheme not in {"http", "https"} or not parsed.hostname:
        raise ValueError("An HTTP(S) endpoint is required")
    if parsed.username or parsed.password or parsed.fragment:
        raise ValueError("URL credentials and fragments are not allowed; use a secret reference")


def field_value(data: dict[str, Any], path: str) -> Any:
    current: Any = data
    for part in path.split("."):
        if not isinstance(current, dict) or part not in current:
            raise ValueError(f"Missing input field: {path}")
        current = current[part]
    return current


def render(event: Event, destination: Destination, accepted_at: float) -> tuple[bytes, str]:
    """Freeze the actual outbound bytes at acceptance, not during retries."""
    from durable_engine.ingestion.record import Record
    from durable_engine.transformation.avro_transformer import CqlMapTransformer
    from durable_engine.transformation.transformer_registry import TransformerRegistry

    data = event.data
    for required in destination.required_fields:
        field_value(data, required)
    if destination.mapping:
        mapped: dict[str, Any] = {}
        size = 0
        for key, path in destination.mapping.items():
            value = field_value(data, path)
            size += len(canonical(value).encode()) + len(key.encode()) + 8
            if size > 1024 * 1024:
                raise ValueError("Mapped data must be at most 1 MiB")
            mapped[key] = value
        data = mapped
    if destination.format == "raw":
        return canonical(data).encode(), "application/json"
    if destination.format == "cloudevents":
        envelope = event.model_dump(mode="json", exclude_none=True)
        envelope["data"] = data
        return canonical(envelope).encode(), "application/cloudevents+json"
    record = Record(
        record_id=event.id,
        data=data,
        source_file=event.source,
        timestamp=event.time.timestamp() if isinstance(event.time, datetime) else accepted_at,
    )
    transformer = (
        CqlMapTransformer()
        if destination.format == "cql_map"
        else TransformerRegistry().get(destination.format)
    )
    payload = transformer.transform(record)
    if len(payload) > 2 * 1024 * 1024:
        raise ValueError("Serialized destination payload must be at most 2 MiB")
    return payload, transformer.content_type
