"""Verification profiles are frozen with the workflow and the document request."""

from __future__ import annotations

import json
import re
import sqlite3
from typing import Any

from jsonschema import Draft202012Validator
from jsonschema.exceptions import SchemaError
from pydantic import BaseModel, ConfigDict, Field

from durable_engine.business.models import SLUG
from durable_engine.durable.rules import Condition, bounded_json
from durable_engine.durable.store import Journal


class Profile(BaseModel):
    model_config = ConfigDict(extra="forbid")
    id: str = Field(pattern=SLUG)
    name: str = Field(min_length=1, max_length=100)
    reference_field: str = Field(pattern=r"^[A-Za-z_][A-Za-z0-9_]{0,63}$")
    field_schema: dict[str, Any]
    rules: list[Condition] = Field(default_factory=list, max_length=30)


def validate_schema(schema: dict[str, Any]) -> None:
    stack: list[Any] = [schema]
    while stack:
        value = stack.pop()
        if isinstance(value, dict):
            if "$ref" in value or "$dynamicRef" in value:
                raise ValueError("Use an inline JSON schema")
            stack.extend(value.values())
        elif isinstance(value, list):
            stack.extend(value)
    try:
        Draft202012Validator.check_schema(schema)
    except SchemaError as exc:
        raise ValueError("Invalid field schema: " + exc.message) from exc


def standard(identifier: str, reference: str, *fields: str, **options: list[str]) -> dict[str, Any]:
    required = [reference, *fields, *options]
    properties: dict[str, Any] = {key: {"type": "string", "pattern": r"\S"} for key in required}
    properties.update({key: {"enum": choices} for key, choices in options.items()})
    return {
        "id": identifier,
        "name": identifier.replace("-", " ").title(),
        "reference_field": reference,
        "revision": 1,
        "rules": [],
        "field_schema": {"type": "object", "required": required, "properties": properties},
    }


BUILTINS = {
    item["id"]: item
    for item in [
        standard("invoice", "po_number", "invoice_number", "supplier_id", "currency"),
        standard("purchase-order", "id", "partner_id", "currency"),
        standard("delivery-receipt", "shipment_id", "recipient", "received_at"),
        standard("inspection-report", "pallet_id", "inspector", decision=["hold", "release"]),
        standard(
            "investigation-report",
            "host_id",
            "analyst",
            "findings",
            verdict=["confirmed", "false_positive", "inconclusive"],
        ),
    ]
}


def profile(db: sqlite3.Connection, identifier: str) -> dict[str, Any]:
    if identifier in BUILTINS:
        return BUILTINS[identifier]
    row = db.execute("SELECT body FROM verification_profiles WHERE id=?", (identifier,)).fetchone()
    if not row:
        raise ValueError("Unknown verification profile")
    return dict(json.loads(row[0]))


def save(db: sqlite3.Connection, body: dict[str, Any], actor: str) -> dict[str, Any]:
    obj = Profile.model_validate(body)
    if obj.id in BUILTINS:
        raise ValueError("Built-in profiles are read-only")
    validate_schema(obj.field_schema)
    old = db.execute("SELECT body FROM verification_profiles WHERE id=?", (obj.id,)).fetchone()
    config = {
        **obj.model_dump(mode="json", by_alias=True),
        "revision": json.loads(old[0])["revision"] + 1 if old else 1,
    }
    db.execute(
        "INSERT OR REPLACE INTO verification_profiles VALUES(?,?)",
        (obj.id, bounded_json(config, 65536)),
    )
    Journal.audit(db, "profile.saved", obj.id, {"actor": actor, "revision": config["revision"]})
    return config


def requested(db: sqlite3.Connection, request_id: str) -> tuple[dict[str, Any], str]:
    row = db.execute(
        "SELECT p.body,r.po_number FROM document_requests r LEFT JOIN request_profiles p ON "
        "p.request_id=r.id WHERE r.id=?",
        (request_id,),
    ).fetchone()
    if not row:
        return BUILTINS["invoice"], ""
    return json.loads(row[0] or "{}") or BUILTINS["invoice"], row[1]


def extract(config: dict[str, Any], extraction: dict[str, Any]) -> dict[str, Any]:
    if config["id"] == "invoice" or extraction["method"] == "structured":
        data = dict(extraction["fields"])
        if config["id"] == "invoice" and "gstin" in data and "supplier_gstin" not in data:
            data["supplier_gstin"] = data.pop("gstin")
        return data
    data = {}
    for line in extraction["raw_text"].splitlines():
        name, separator, value = line.partition(":")
        if separator:
            key = re.sub(r"[^a-z0-9]+", "_", name.strip().lower())
            if key in config["field_schema"].get("properties", {}):
                data[key] = value.strip()
    return data


def verify(
    db: sqlite3.Connection,
    config: dict[str, Any],
    data: dict[str, Any],
    partner: str,
    reference: str = "",
    *,
    identifier: str = "",
    file_hash: str = "",
) -> dict[str, Any]:
    from durable_engine.business import payables
    from durable_engine.business.documents import match_invoice, po_for

    if not isinstance(data, dict):
        raise ValueError("Document fields must be an object")
    kind = config["id"]
    report: dict[str, Any] = {"errors": []}
    if kind == "invoice":
        report = match_invoice(
            data, po_for(db, str(data.get("po_number", ""))), partner, receiving_db=db
        )
        payables.duplicates(db, data, partner, report, identifier, file_hash)
    elif kind == "purchase-order":
        po = po_for(db, str(data.get("id", "")))
        report = match_invoice(
            {
                "invoice_number": "purchase-order",
                "po_number": data.get("id"),
                "supplier_id": data.get("partner_id"),
                "currency": data.get("currency"),
                "items": data.get("items"),
                "total": data.get("total"),
            },
            po,
            partner,
        )
    else:
        for error in Draft202012Validator(config["field_schema"]).iter_errors(data):
            report["errors"].append(f"{error.json_path} {error.message[:300]}")
            if len(report["errors"]) >= 20:
                break
        for index, rule in enumerate(config["rules"]):
            if not Condition.model_validate(rule).matches(
                {"fields": data, "reference": reference, "partner_id": partner}
            ):
                report["errors"].append(f"Verification rule {index + 1} failed")
    if "partner_id" in data and data["partner_id"] != partner:
        report["errors"].append("Partner does not match this case")
    field = config["reference_field"]
    if not data.get(field) or (reference and data.get(field) != reference):
        report["errors"].append(
            "Invoice does not match the requested purchase order"
            if kind == "invoice"
            else f"Check reference field {field}"
        )
    return {
        **report,
        "reference": data.get(field, ""),
        "profile": kind,
        "revision": config["revision"],
        "valid": not report["errors"],
    }


def lifecycle(
    db: sqlite3.Connection,
    request: sqlite3.Row | None,
    case: str,
    identifier: str,
    validation: dict[str, Any],
    state: str,
    fields: dict[str, Any],
) -> None:
    from durable_engine.business.events import emit

    data = {
        "document_id": identifier,
        "profile": validation["profile"],
        "valid": validation["valid"],
    }
    if state == "approved":
        data["fields"] = fields
    names = [state]
    if state == "approved":
        names.insert(0, "verified")
    for name in names:
        for prefix in (
            ["document", "invoice"] if validation["profile"] == "invoice" else ["document"]
        ):
            emit(
                db,
                prefix + "." + name,
                data,
                case,
                request["run_id"] if request else "",
                request["node_id"] if request else "",
            )
