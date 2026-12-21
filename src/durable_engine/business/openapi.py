"""Public business workspace schemas and routes, also consumed by external clients."""

from __future__ import annotations

import re
from typing import Any

from durable_engine.business.documents import Invoice
from durable_engine.business.models import Connection, SyncConfig, Workflow


def extend(paths: dict[str, Any], schemas: dict[str, Any]) -> None:
    for model in (Connection, Workflow, SyncConfig, Invoice):
        schema = model.model_json_schema(ref_template="#/components/schemas/{model}")
        schemas.update(schema.pop("$defs", {}))
        schemas[model.__name__] = schema
    definitions = {
        "WorkflowStart": (
            ["workflow_id", "input"],
            {
                "workflow_id": {"type": "string"},
                "input": {"type": "object"},
                "request_key": {"type": "string", "maxLength": 200},
                "case_id": {"type": "string"},
            },
        ),
        "ApprovalDecision": (
            ["version", "decision", "note"],
            {
                "version": {"type": "integer"},
                "decision": {"enum": ["approve", "reject"]},
                "changes": {"type": "object"},
                "note": {"type": "string", "minLength": 1},
            },
        ),
        "DocumentReview": (
            ["version", "fields", "decision", "note"],
            {
                "version": {"type": "integer"},
                "fields": {"$ref": "#/components/schemas/Invoice"},
                "decision": {"enum": ["approve", "reject"]},
                "note": {"type": "string", "minLength": 1},
            },
        ),
        "DocumentValidation": (["fields"], {"fields": {"type": "object"}}),
        "PublishTemplate": (
            ["workflow_id", "revision", "id", "name"],
            {
                "workflow_id": {"type": "string"},
                "revision": {"type": "integer", "minimum": 1},
                "id": {"type": "string"},
                "name": {"type": "string"},
            },
        ),
        "TemplateSelections": (
            [],
            {"connections": {"type": "object", "additionalProperties": {"type": "string"}}},
        ),
        "RecordUpdate": (
            ["data", "expected_version"],
            {"data": {"type": "object"}, "expected_version": {"type": "integer", "minimum": 0}},
        ),
        "CaseNote": (["text"], {"text": {"type": "string", "minLength": 1, "maxLength": 4000}}),
        "SyncStart": ([], {"dry_run": {"type": "boolean", "default": True}}),
        "SyncResolution": (
            ["side", "note"],
            {"side": {"enum": ["left", "right"]}, "note": {"type": "string", "minLength": 1}},
        ),
    }
    for name, (required, properties) in definitions.items():
        schemas[name] = {"type": "object", "required": required, "properties": properties}

    def route(path: str, method: str, summary: str, body: str = "") -> None:
        operation: dict[str, Any] = {
            "summary": summary,
            "tags": ["Business workspace"],
            "parameters": [
                {"name": name, "in": "path", "required": True, "schema": {"type": "string"}}
                for name in re.findall(r"\{(\w+)\}", path)
            ],
            "responses": {
                "201"
                if method == "post" and path in {"/purchase-orders", "/templates"}
                else "202"
                if path == "/runs" and method == "post" or path.endswith("/run")
                else "200": {"description": summary},
                "400": {"description": "Invalid input"},
                "401": {"description": "Missing or invalid token"},
                "403": {"description": "Role does not allow this operation"},
                "409": {"description": "State or version changed"},
            },
        }
        if body:
            operation["requestBody"] = {
                "required": True,
                "content": {
                    "application/json": {"schema": {"$ref": "#/components/schemas/" + body}}
                },
            }
        paths.setdefault("/v1/business" + path, {})[method] = operation

    for path in (
        "me",
        "status",
        "templates",
        "runs",
        "runs/{id}",
        "approvals",
        "cases",
        "cases/{id}",
        "documents",
        "documents/{id}",
        "purchase-orders",
        "sync-runs/{id}",
        "portal/inbox",
        "portal/documents/{id}",
    ):
        route("/" + path, "get", "Read " + path.replace("/", " "))
    for kind, model_name in (
        ("workflows", "Workflow"),
        ("applications", "Connection"),
        ("synchronizations", "SyncConfig"),
    ):
        route("/" + kind, "get", "List current " + kind)
        route("/" + kind + "/{id}", "get", "Read current " + kind + " definition")
        route("/" + kind + "/{id}", "put", "Save a versioned " + kind + " definition", model_name)
    for path, summary, body in (
        ("/templates", "Save a workflow revision as a reusable template", "PublishTemplate"),
        ("/runs", "Start a workflow using a stable request key", "WorkflowStart"),
        ("/runs/{id}/steps/{step}/retry", "Authorize retry with recorded reason", "ReplayRequest"),
        (
            "/templates/{id}/install",
            "Install a template with selected applications",
            "TemplateSelections",
        ),
        (
            "/approvals/{id}/decide",
            "Review, edit, approve or reject a proposal",
            "ApprovalDecision",
        ),
        ("/cases/{id}/notes", "Add a case timeline note", "CaseNote"),
        (
            "/documents/{id}/validate",
            "Check corrected fields against the requested purchase order",
            "DocumentValidation",
        ),
        (
            "/documents/{id}/review",
            "Record review and release matching document fields",
            "DocumentReview",
        ),
        ("/synchronizations/{id}/run", "Start synchronization; preview by default", "SyncStart"),
        ("/sync-runs/{id}/apply", "Apply a version-checked preview", ""),
        (
            "/sync-conflicts/{id}/resolve",
            "Choose the authoritative value for a field difference",
            "SyncResolution",
        ),
    ):
        route(path, "post", summary, body)
    schemas["PurchaseOrder"] = {
        "type": "object",
        "required": ["id", "partner_id", "currency", "total", "items"],
        "properties": {
            "id": {"type": "string"},
            "partner_id": {"type": "string"},
            "currency": {"type": "string"},
            "total": {"type": "string"},
            "items": {"type": "array", "items": {"$ref": "#/components/schemas/Item"}},
        },
    }
    route("/purchase-orders", "post", "Create an immutable purchase order", "PurchaseOrder")
    route(
        "/applications/{id}/records/{collection}", "get", "Read versioned local application records"
    )
    route(
        "/applications/{id}/records/{collection}/{record}",
        "put",
        "Update a local record using its expected version",
        "RecordUpdate",
    )
    for path in ("/documents/upload", "/portal/upload"):
        route(path, "post", "Upload a document for extraction and review")
        op = paths["/v1/business" + path]["post"]
        op["responses"]["201"] = op["responses"].pop("200")
        op["requestBody"] = {
            "required": True,
            "content": {
                "multipart/form-data": {
                    "schema": {
                        "type": "object",
                        "required": ["file", "case_id"],
                        "properties": {
                            "file": {"type": "string", "format": "binary"},
                            "case_id": {"type": "string"},
                            "request_id": {"type": "string"},
                            "partner_id": {"type": "string"},
                        },
                    }
                }
            },
        }
    for path in (
        "/documents/{id}/download",
        "/portal/documents/{id}/download",
        "/samples/invoice.pdf",
        "/portal/sample-invoice.pdf",
    ):
        route(path, "get", "Download original document or example invoice")
        paths["/v1/business" + path]["get"]["responses"]["200"]["content"] = {
            "application/octet-stream": {"schema": {"type": "string", "format": "binary"}}
        }
