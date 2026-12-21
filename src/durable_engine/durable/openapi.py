"""Machine-readable contracts for every public v1 route."""

from __future__ import annotations

from typing import Any

from durable_engine.durable.models import Destination, Event, Pipeline


def definition(authenticated: bool = False) -> dict[str, Any]:
    schemas = {}
    for model in (Event, Destination, Pipeline):
        schema = model.model_json_schema(ref_template="#/components/schemas/{model}")
        schemas.update(schema.pop("$defs", {}))
        schemas[model.__name__] = schema
    schemas["ReplayRequest"] = {
        "type": "object",
        "required": ["reason"],
        "properties": {
            "reason": {"type": "string", "minLength": 1},
            "force": {"type": "boolean", "default": False},
        },
    }
    schemas["ResolutionRequest"] = {
        "type": "object",
        "required": ["decision", "reason", "evidence"],
        "properties": {
            "decision": {"type": "string", "enum": ["committed", "not_applied"]},
            "reason": {"type": "string", "minLength": 1},
            "evidence": {"type": "string", "minLength": 1},
        },
    }
    paths: dict[str, Any] = {}

    def operation(
        path: str,
        method: str,
        description: str,
        body: str = "",
        responses: dict[str, str] | None = None,
    ) -> dict[str, Any]:
        result: dict[str, Any] = {
            "summary": description,
            "responses": {
                status: {"description": text}
                for status, text in (responses or {"200": description}).items()
            },
        }
        for parameter in ("pipeline", "delivery"):
            if "{" + parameter + "}" in path:
                result.setdefault("parameters", []).append(
                    {
                        "name": parameter,
                        "in": "path",
                        "required": True,
                        "schema": {"type": "string"},
                    }
                )
        if body:
            result["requestBody"] = {
                "required": True,
                "content": {
                    "application/json": {
                        "schema": {"$ref": "#/components/schemas/" + body},
                    }
                },
            }
        paths.setdefault(path, {})[method] = result
        return result

    operation("/v1/pipelines", "get", "List current pipeline revisions")
    operation(
        "/v1/pipelines/{pipeline}", "put", "Create an immutable pipeline revision", "Pipeline"
    )
    event = operation(
        "/v1/pipelines/{pipeline}/events",
        "post",
        "Accept an event and all delivery jobs atomically",
        "Event",
        {
            "202": "Persisted; destination/business completion is asynchronous",
            "200": "Identical event already accepted",
            "400": "Invalid event or destination mapping",
            "401": "Invalid token or ingress signature",
            "404": "Pipeline does not exist",
            "409": "Identity conflict or pipeline paused",
            "503": "Backlog full; retry the same source/event ID after Retry-After",
        },
    )
    event["description"] = (
        "Optional HMAC authentication signs timestamp + '.' + the exact body bytes "
        "with SHA-256; timestamp tolerance is 300 seconds."
    )
    event["parameters"] += [
        {"name": name, "in": "header", "schema": {"type": "string"}}
        for name in ("X-Engine-Timestamp", "X-Engine-Signature")
    ]
    ledger = operation("/v1/deliveries", "get", "Page through the delivery ledger")
    ledger["parameters"] = [
        {
            "name": "limit",
            "in": "query",
            "schema": {"type": "integer", "minimum": 1, "maximum": 500, "default": 100},
        },
        {"name": "after", "in": "query", "schema": {"type": "integer", "minimum": 0, "default": 0}},
        {
            "name": "state",
            "in": "query",
            "schema": {
                "type": "string",
                "enum": ["", "pending", "inflight", "retry", "failed", "uncertain", "succeeded"],
            },
        },
    ]
    operation(
        "/v1/deliveries/{delivery}",
        "get",
        "Inspect frozen payload, configuration, receipt and attempts",
    )
    operation(
        "/v1/deliveries/{delivery}/replay",
        "post",
        "Replay failed delivery; uncertain requires force=true",
        "ReplayRequest",
    )
    operation(
        "/v1/deliveries/{delivery}/resolve",
        "post",
        "Record an operator investigation of an uncertain outcome",
        "ResolutionRequest",
    )
    for path, description in {
        "status": "Persisted counts, current pipelines and recent worker heartbeats",
        "verify": "Verify one database snapshot against hashes and the local audit chain",
        "capabilities": "Read connection, security and size limits",
        "openapi.json": "Read this OpenAPI 3.1 contract",
        "lab": "Read experiment progress and latest measured evidence",
        "metrics": "Prometheus text exposition",
    }.items():
        operation("/v1/" + path, "get", description)
    health = operation(
        "/v1/health",
        "get",
        "Readiness",
        responses={
            "200": "Journal and recent worker available",
            "503": "Journal unavailable or no recent worker",
        },
    )
    health["security"] = []
    operation(
        "/v1/lab",
        "post",
        "Start isolated local process-crash and network-failure experiments",
        responses={"202": "Experiment started", "409": "An experiment is already running"},
    )
    from durable_engine.business.openapi import extend

    extend(paths, schemas)
    return {
        "openapi": "3.1.0",
        "info": {"title": "Durable Engine integration API", "version": "1.0.0"},
        "components": {
            "schemas": schemas,
            "securitySchemes": {"bearer": {"type": "http", "scheme": "bearer"}},
        },
        "security": [{"bearer": []}] if authenticated else [],
        "paths": paths,
    }
