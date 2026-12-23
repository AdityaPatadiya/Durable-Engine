"""Persistent workspace template library and optional fictional starter records."""

from __future__ import annotations

import json
import os
import sqlite3
import time
from pathlib import Path
from typing import Any

from durable_engine.business.connectors import CATALOG, put_record
from durable_engine.business.documents import insert_po
from durable_engine.business.models import SyncConfig, Workflow
from durable_engine.business.store import BusinessStore, definition
from durable_engine.durable.rules import bounded_json
from durable_engine.durable.store import ConflictError, Journal


def _examples(db: sqlite3.Connection) -> dict[str, str]:
    data = json.loads(Path(__file__).with_name("examples.json").read_text(encoding="utf-8"))
    po = data["purchase_order"]
    # Never replace an existing product or make a sample PDF from a user's order.
    if db.execute("SELECT 1 FROM purchase_orders WHERE id != 'PO-DEMO-1001'").fetchone():
        return {}
    if db.execute(
        "SELECT 1 FROM app_records WHERE id != 'SKU-001' AND "
        "((connection_id='local-warehouse' AND collection='inventory') OR "
        "(connection_id='local-storefront' AND collection='products'))"
    ).fetchone():
        return {}
    # An existing connector may export local inventory through a scheduled sync.
    if db.execute(
        "SELECT 1 FROM definitions WHERE kind='connection' AND json_extract(body,'$.kind')='http'"
    ).fetchone():
        return {}
    for product in data["products"]:
        overrides = product.pop("storefront", {})
        sku = product["sku"]
        product["example"] = True
        listing = {**product, **overrides}
        quantity = listing.pop("quantity")
        listing.setdefault("stock", quantity)
        put_record(db, "local-warehouse", "inventory", sku, product, 0)
        put_record(db, "local-storefront", "products", sku, listing, 0)
    from durable_engine.business.payables import receive

    insert_po(db, po, "setup")
    receive(db, data["example_receipt"], "setup", sample=True)
    return {
        "po_number": po["id"],
        "partner_id": po["partner_id"],
        "supplier_name": data["supplier_name"],
        "invoice_number": data["invoice_number"],
    }


def _save(db: sqlite3.Connection, item: dict[str, Any], source: str, actor: str) -> None:
    identifier = item["definition"]["id"]
    db.execute(
        "INSERT INTO templates VALUES(?,?,?,?,?)",
        (identifier, item["kind"], bounded_json(item), source, time.time()),
    )
    Journal.audit(db, "business.template_saved", identifier, {"actor": actor, "source": source})


def seed(store: BusinessStore) -> None:
    with store.journal.lock:
        db = store.journal.db
        if db.execute("SELECT 1 FROM business_meta WHERE key='starter_examples'").fetchone():
            return
    for profile in (
        "warehouse",
        "storefront",
        "ticketing",
        "logistics",
        "notifications",
        "accounts",
    ):
        identifier = "local-" + profile
        try:
            store.get("connection", identifier)
        except KeyError:
            store.put(
                "connection",
                {
                    "id": identifier,
                    "name": "Local " + CATALOG[profile]["name"],
                    "kind": "local",
                    "profile": profile,
                },
                "setup",
            )
    with store.journal.transaction() as db:
        if db.execute("SELECT 1 FROM business_meta WHERE key='starter_examples'").fetchone():
            return
        enabled = os.getenv("DURABLE_ENGINE_EXAMPLES", "1") == "1"
        example = _examples(db) if enabled else {}
        starters = json.loads(
            Path(__file__).with_name("templates.json").read_text(encoding="utf-8")
        )
        for item in starters:
            config = item["definition"]
            if item["kind"] == "workflow":
                if not example:
                    config["sample_input"] = {}
                Workflow.model_validate(config)
            else:
                SyncConfig.model_validate(config)
            _save(db, item, "starter", "setup")
        db.execute(
            "INSERT INTO business_meta VALUES('starter_examples',?)", (bounded_json(example),)
        )


def examples(store: BusinessStore) -> dict[str, str]:
    with store.journal.lock:
        row = store.journal.db.execute(
            "SELECT value FROM business_meta WHERE key='starter_examples'"
        ).fetchone()
    return dict(json.loads(row[0])) if row else {}


def catalog(store: BusinessStore) -> list[dict[str, Any]]:
    with store.journal.lock:
        rows = store.journal.db.execute("SELECT * FROM templates ORDER BY created,id").fetchall()
    items = []
    for row in rows:
        item = json.loads(row["body"])
        config = item["definition"]
        items.append(
            {
                "id": row["id"],
                "name": config["name"],
                "description": config.get("description", ""),
                "source": row["source"],
                **item,
            }
        )
    return items


def publish(store: BusinessStore, body: dict[str, Any], actor: str) -> dict[str, Any]:
    """Save an independent, manually started copy of the selected workflow revision."""
    if not isinstance(body, dict) or not all(
        isinstance(body.get(k), str) and body[k].strip() for k in ("workflow_id", "id", "name")
    ):
        raise ValueError("Workflow ID, template ID and name are required")
    with store.journal.transaction() as db:
        config = definition(db, "workflow", body["workflow_id"])
        if type(body.get("revision")) is not int or config.pop("revision") != body["revision"]:
            raise ConflictError("The workflow changed. Refresh and select the current revision.")
        config.update(id=body["id"], name=body["name"].strip(), trigger=None)
        for step in config["steps"]:
            if step["kind"] == "trigger":
                step.update(kind="set", inputs={})
        Workflow.model_validate(config)
        if db.execute(
            "SELECT id FROM templates WHERE id=? UNION "
            "SELECT id FROM definitions WHERE kind='workflow' AND id=?",
            (config["id"], config["id"]),
        ).fetchone():
            raise ConflictError("Choose an unused template and workflow ID")
        _save(db, {"kind": "workflow", "definition": config}, "workspace", actor)
    return {"id": config["id"], "name": config["name"]}


def install_template(
    store: BusinessStore, identifier: str, actor: str, connections: dict[str, Any] | None = None
) -> dict[str, Any]:
    with store.journal.lock:
        row = store.journal.db.execute(
            "SELECT body FROM templates WHERE id=?", (identifier,)
        ).fetchone()
    item = json.loads(row[0]) if row else None
    if item is None:
        raise KeyError("Template not found")
    connections = connections or {}
    if not isinstance(connections, dict):
        raise ValueError("Connection selections must be an object")
    definition = item["definition"]
    allowed = (
        {
            step["connection"]
            for step in definition["steps"]
            if step["kind"] in {"action", "compensation"}
        }
        if item["kind"] == "workflow"
        else {definition["left_connection"], definition["right_connection"]}
    )
    if set(connections) - allowed:
        raise ValueError("Unknown application selection")
    for original, replacement in connections.items():
        connection = store.get("connection", replacement)
        required = (
            [
                step["operation"]
                for step in definition["steps"]
                if step.get("connection") == original
            ]
            if item["kind"] == "workflow"
            else ["records.list", "records.put"]
        )
        operations = set(CATALOG[connection["profile"]]["operations"]) | set(
            connection.get("operations", {})
        )
        if not connection["enabled"] or not set(required) <= operations:
            raise ValueError("Selected application does not support the required actions")
    if item["kind"] == "workflow":
        for step in definition["steps"]:
            if step["kind"] in {"action", "compensation"}:
                step["connection"] = connections.get(step["connection"], step["connection"])
    else:
        for side in ("left_connection", "right_connection"):
            definition[side] = connections.get(definition[side], definition[side])
    return {"kind": item["kind"], "definition": store.put(item["kind"], item["definition"], actor)}
