"""Public business workspace schemas and routes, also consumed by external clients."""

from __future__ import annotations

import re
from typing import Any

from durable_engine.business.authenticity import Policy
from durable_engine.business.documents import Invoice
from durable_engine.business.models import Connection, SyncConfig, Workflow
from durable_engine.business.partner_services import PartnerServices
from durable_engine.business.payables import GoodsReceipt


def extend(paths: dict[str, Any], schemas: dict[str, Any]) -> None:
    from durable_engine.business.erp import Export
    from durable_engine.business.events import Subscription
    from durable_engine.business.exchange import Resolution, Send
    from durable_engine.business.verification import Profile

    for model in (
        Connection,
        Workflow,
        SyncConfig,
        GoodsReceipt,
        Export,
        Resolution,
        Send,
        PartnerServices,
        Policy,
        Invoice,
        Profile,
        Subscription,
    ):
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
                "risk_acknowledged": {"type": "boolean"},
                "version": {"type": "integer"},
                "fields": {"type": "object"},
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
        if method == "get":
            for name in {
                "/explorer": ["source", "state", "q", "before"],
                "/activity": ["kind", "offset"],
                "/goods-receipts": ["po_number"],
                "/documents/{id}/versions": ["baseline"],
            }.get(path, []):
                operation["parameters"].append(
                    {
                        "name": name,
                        "in": "query",
                        "required": name == "po_number",
                        "schema": {"type": "integer" if name in {"before", "offset"} else "string"},
                    }
                )
        if body:
            operation["requestBody"] = {
                "required": True,
                "content": {
                    "application/json": {"schema": {"$ref": "#/components/schemas/" + body}}
                },
            }
        paths.setdefault("/v1/business" + path, {})[method] = operation

    schemas["Callback"] = {"type": "object"}
    schemas["FileImport"] = {
        "type": "object",
        "required": ["pipeline", "format", "content"],
        "properties": {
            key: {"type": "string"}
            for key in ("pipeline", "format", "content", "columns", "event_type")
        },
    }
    route("/subscriptions/{id}", "put", "Save an event subscription", "Subscription")
    route("/verification-profiles/{id}", "put", "Save a verification profile", "Profile")
    route("/routes/{id}/retry", "post", "Retry a failed route")
    route("/runs/{id}/steps/{step}/callback", "post", "Complete a callback", "Callback")
    schemas["GSTLookup"] = {
        "type": "object",
        "required": ["partner_id"],
        "properties": {"partner_id": {"type": "string"}},
    }
    schemas["MailRetry"] = {
        "type": "object",
        "properties": {"accept_duplicate": {"type": "boolean"}},
    }
    route("/partner-services", "get", "Inspect partner settings, email activity and GST checks")
    route(
        "/partner-services", "post", "Save partner routing and GST requirements", "PartnerServices"
    )
    route("/partner-services/gst", "post", "Refresh supplier GST registration", "GSTLookup")
    route("/partner-services/check", "post", "Poll the configured IMAP inbox")
    route("/partner-services/mail/{id}/retry", "post", "Retry a decision email", "MailRetry")
    route("/partner-services/import", "post", "Import a saved email")
    paths["/v1/business/partner-services/import"]["post"]["requestBody"] = {
        "required": True,
        "content": {"message/rfc822": {"schema": {"type": "string", "format": "binary"}}},
    }
    route(
        "/invoice-exchange", "get", "List approved invoices, ERP destinations and delivery receipts"
    )
    route("/invoice-exchange/{id}/preview", "post", "Preview invoice bytes", "Export")
    route("/invoice-exchange/{id}/send", "post", "Submit a confirmed ERP posting", "Send")
    route(
        "/invoice-exchange/{id}/reconcile",
        "post",
        "Resolve an uncertain ERP delivery by attempt ID",
        "Resolution",
    )
    route("/imports", "post", "Import a text file", "FileImport")
    schemas["Attachment"] = {
        "type": "object",
        "required": ["partner_id"],
        "properties": {"partner_id": {"type": "string"}},
    }
    route("/attachments/{id}", "post", "Enable source application feedback", "Attachment")
    schemas["Tour"] = {"type": "object", "properties": {"kind": {"enum": ["shipment", "security"]}}}
    route("/tour", "post", "Start an isolated demonstration", "Tour")
    route("/examples/install", "post", "Install local incident and shipment examples")
    for path in (
        "workspace",
        "activity",
        "explorer",
        "explorer/{id}",
        "tour",
        "routing",
        "me",
        "status",
        "templates",
        "runs",
        "runs/{id}",
        "approvals",
        "cases",
        "cases/{id}",
        "documents",
        "document-issuers",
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
    schemas["VoidReceipt"] = {
        "type": "object",
        "required": ["reason"],
        "properties": {"reason": {"type": "string", "minLength": 1, "maxLength": 1000}},
    }
    route("/goods-receipts", "get", "View quantities received by purchase order")
    route("/goods-receipts", "post", "Record accepted goods", "GoodsReceipt")
    paths["/v1/business/goods-receipts"]["post"]["responses"]["201"] = {
        "description": "Receipt created"
    }
    route("/goods-receipts/{id}/void", "post", "Void an unbilled receipt", "VoidReceipt")
    route("/document-issuers", "post", "Register or rotate a partner signing certificate", "Policy")
    route("/documents/{id}/versions", "get", "Compare submissions and reviewer edits")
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
    route("/audit", "post", "Audit a purchase register export for money at risk")
    route("/audit/sample", "get", "Download the fictional sample purchase register")
    paths["/v1/business/audit/sample"]["get"]["responses"]["200"]["content"] = {
        "text/csv": {"schema": {"type": "string"}}
    }
    paths["/v1/business/audit"]["post"]["requestBody"] = {
        "required": True,
        "content": {
            "multipart/form-data": {
                "schema": {
                    "type": "object",
                    "required": ["file"],
                    "properties": {
                        "file": {
                            "type": "string",
                            "format": "binary",
                            "description": "Purchase register as .xlsx or CSV",
                        },
                        "company_gstin": {"type": "string"},
                        "company_name": {"type": "string"},
                        "mapping": {
                            "type": "string",
                            "description": "Optional JSON object of field to column numbers",
                        },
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
