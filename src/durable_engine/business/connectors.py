"""Guided application connectors and persistent local business applications."""

from __future__ import annotations

import asyncio
import hashlib
import hmac
import json
import os
import sqlite3
import time
import uuid
from dataclasses import dataclass
from typing import Any
from urllib.parse import quote

import httpx

from durable_engine.business.store import BusinessStore
from durable_engine.durable.connectors import Outcome
from durable_engine.durable.models import Destination, canonical, digest
from durable_engine.durable.rules import bounded_json
from durable_engine.durable.store import ConflictError

CATALOG: dict[str, Any] = {
    "warehouse": {
        "name": "Warehouse",
        "description": "Inventory availability and reservations",
        "operations": {
            "stock.release": {
                "name": "Release reservation",
                "fields": ["reservation_id"],
                "outputs": ["reservation_id", "status"],
            },
            "stock.check": {
                "name": "Check stock",
                "fields": ["sku", "quantity"],
                "outputs": ["available", "quantity", "sku"],
            },
            "stock.reserve": {
                "name": "Reserve stock",
                "fields": ["sku", "quantity", "order_id"],
                "outputs": ["reservation_id", "sku", "quantity"],
            },
            "records.list": {
                "name": "List records",
                "fields": ["collection"],
                "outputs": ["records"],
            },
            "records.put": {
                "name": "Update record",
                "fields": ["collection", "id", "data", "expected_version"],
                "outputs": ["record"],
            },
        },
    },
    "storefront": {
        "name": "Storefront",
        "description": "Products, prices and customer orders",
        "operations": {
            "order.create": {
                "name": "Create order",
                "fields": ["order_id", "sku", "quantity", "amount"],
                "outputs": ["order_id", "status"],
            },
            "records.list": {
                "name": "List records",
                "fields": ["collection"],
                "outputs": ["records"],
            },
            "records.put": {
                "name": "Update record",
                "fields": ["collection", "id", "data", "expected_version"],
                "outputs": ["record"],
            },
        },
    },
    "ticketing": {
        "name": "Ticketing",
        "description": "Investigation and exception tickets",
        "operations": {
            "ticket.close": {
                "name": "Close reviewed ticket",
                "fields": ["ticket_id", "verdict"],
                "outputs": ["ticket_id", "status", "verdict"],
            },
            "ticket.create": {
                "name": "Create ticket",
                "fields": ["title", "description", "severity"],
                "outputs": ["ticket_id", "url", "status"],
            },
            "records.list": {
                "name": "List records",
                "fields": ["collection"],
                "outputs": ["records"],
            },
            "records.put": {
                "name": "Update record",
                "fields": ["collection", "id", "data", "expected_version"],
                "outputs": ["record"],
            },
        },
    },
    "logistics": {
        "name": "Logistics",
        "description": "Shipments and approved delivery changes",
        "operations": {
            "shipment.create": {
                "name": "Create shipment",
                "fields": ["order_id", "reservation_id", "address"],
                "outputs": ["shipment_id", "status"],
            },
            "shipment.decision": {
                "name": "Hold or release a pallet",
                "fields": ["pallet_id", "decision", "reason"],
                "outputs": ["instruction_id", "status", "pallet_id"],
            },
            "shipment.change": {
                "name": "Approve shipment change",
                "fields": ["pallet_id", "destination", "reason"],
                "outputs": ["instruction_id", "status"],
            },
            "records.list": {
                "name": "List records",
                "fields": ["collection"],
                "outputs": ["records"],
            },
        },
    },
    "notifications": {
        "name": "Notifications",
        "description": "Local notification inbox or an HTTP notification service",
        "operations": {
            "notification.send": {
                "name": "Send notification",
                "fields": ["recipient", "message"],
                "outputs": ["notification_id", "status"],
            },
            "records.list": {
                "name": "List records",
                "fields": ["collection"],
                "outputs": ["records"],
            },
        },
    },
    "accounts": {
        "name": "Accounts",
        "description": "Receive reviewed invoices",
        "operations": {
            "invoice.register": {
                "name": "Register approved invoice",
                "fields": ["document_id", "invoice_number", "po_number", "amount"],
                "outputs": ["invoice_id", "status"],
            },
            "records.list": {
                "name": "List records",
                "fields": ["collection"],
                "outputs": ["records"],
            },
        },
    },
    "generic": {
        "name": "Versioned REST application",
        "description": "Record list/update contract with optimistic concurrency",
        "operations": {
            "records.list": {
                "name": "List records",
                "fields": ["collection"],
                "outputs": ["records"],
            },
            "records.put": {
                "name": "Update record",
                "fields": ["collection", "id", "data", "expected_version"],
                "outputs": ["record"],
            },
        },
    },
    "webhook": {
        "name": "HTTP webhook",
        "description": "POST a structured payload to your service",
        "operations": {
            "webhook.send": {"name": "POST payload", "fields": ["payload"], "outputs": ["response"]}
        },
    },
    "github": {
        "name": "GitHub Issues",
        "description": "Create an investigation issue using a token from the worker environment",
        "operations": {
            "ticket.create": {
                "name": "Create GitHub issue",
                "fields": ["title", "description"],
                "outputs": ["number", "html_url", "title"],
            }
        },
    },
}


def operations_for(connection: dict[str, Any]) -> dict[str, Any]:
    result = dict(CATALOG[connection["profile"]]["operations"])
    for key in connection.get("operations", {}):
        result.setdefault(key, {"name": key, "fields": [], "outputs": []})
    return result


def prepare(connection: dict[str, Any], operation: str, inputs: dict[str, Any]) -> dict[str, Any]:
    if not connection.get("enabled", True):
        raise ValueError("Application connection is disabled")
    if operation not in operations_for(connection):
        raise ValueError("Operation is not available on this application")
    request = {"operation": operation, "inputs": inputs, "safe": connection["kind"] == "local"}
    if connection["kind"] == "local":
        return request
    spec = connection.get("operations", {}).get(operation)
    if spec is None:
        if connection["profile"] == "github":
            owner = connection.get("settings", {}).get("owner", "")
            repo = connection.get("settings", {}).get("repo", "")
            if not owner or not repo:
                raise ValueError("GitHub connector needs repository owner and name")
            spec = {
                "method": "POST",
                "path": f"/repos/{quote(owner, safe='')}/{quote(repo, safe='')}/issues",
                "idempotency": "none",
            }
        elif operation == "webhook.send":
            spec = {
                "method": "POST",
                "path": connection.get("settings", {}).get("path", "/events"),
                "idempotency": "none",
            }
        elif operation == "records.list":
            spec = {"method": "GET", "path": "/collections/{collection}", "idempotency": "key"}
        elif operation == "records.put":
            spec = {"method": "PUT", "path": "/collections/{collection}/{id}", "idempotency": "key"}
        else:
            spec = {"method": "POST", "path": "/actions/" + operation, "idempotency": "key"}
    import re

    path = re.sub(
        r"\{([A-Za-z_][A-Za-z0-9_]*)\}",
        lambda m: quote(str(inputs[m.group(1)]), safe=""),
        spec["path"],
    )
    if not path.startswith("/") or path.startswith("//"):
        raise ValueError("Invalid operation path")
    payload = inputs
    if connection["profile"] == "github":
        payload = {"title": inputs["title"], "body": inputs.get("description", "")}
    elif operation == "webhook.send":
        payload = inputs.get("payload", inputs)
    request.update(
        url=connection["base_url"].rstrip("/") + path,
        method=spec["method"],
        payload=payload,
        safe=spec["method"] == "GET" or spec.get("idempotency") == "key",
    )
    bounded_json(request)
    return request


def records(db: sqlite3.Connection, connection_id: str, collection: str) -> list[dict[str, Any]]:
    return [
        {"id": r["id"], "data": json.loads(r["body"]), "version": r["version"]}
        for r in db.execute(
            (
                "SELECT * FROM app_records WHERE connection_id=? AND collection=? ORDER BY id"
                " LIMIT 1000"
            ),
            (connection_id, collection),
        )
    ]


def put_record(
    db: sqlite3.Connection,
    connection_id: str,
    collection: str,
    identifier: str,
    data: dict[str, Any],
    expected: int | None = None,
) -> dict[str, Any]:
    if not identifier or len(identifier) > 200 or not collection or len(collection) > 100:
        raise ValueError("Invalid record identity")
    row = db.execute(
        "SELECT version FROM app_records WHERE connection_id=? AND collection=? AND id=?",
        (connection_id, collection, identifier),
    ).fetchone()
    version = row[0] if row else 0
    if expected is not None and expected != version:
        raise ConflictError("Record changed since it was read; refresh before applying")
    db.execute(
        "INSERT INTO app_records VALUES(?,?,?,?,?,?) "
        "ON CONFLICT(connection_id,collection,id) DO UPDATE "
        "SET body=excluded.body,version=excluded.version,updated=excluded.updated",
        (connection_id, collection, identifier, bounded_json(data), version + 1, time.time()),
    )
    return {"id": identifier, "data": data, "version": version + 1}


def local_action(
    store: BusinessStore, connection: dict[str, Any], request: dict[str, Any], key: str
) -> dict[str, Any]:
    connection_id = connection["id"]
    operation = request["operation"]
    data = request["inputs"]
    request_hash = digest(canonical([connection_id, operation, data]))
    output: dict[str, Any]
    with store.journal.transaction() as db:
        receipt = db.execute("SELECT * FROM action_receipts WHERE id=?", (key,)).fetchone()
        if receipt:
            if receipt["request_hash"] != request_hash:
                raise ConflictError("Action identity already belongs to different input")
            return dict(json.loads(receipt["output"]))
        if operation == "invoice.register":
            from durable_engine.business.payables import check_registration

            check_registration(db, data)
        if operation == "records.list":
            output = {"records": records(db, connection_id, str(data["collection"]))}
        elif operation == "records.put":
            output = {
                "record": put_record(
                    db,
                    connection_id,
                    str(data["collection"]),
                    str(data["id"]),
                    data["data"],
                    int(data["expected_version"]),
                )
            }
        elif operation == "ticket.close":
            ticket = db.execute(
                "SELECT body,version FROM app_records WHERE connection_id=? "
                "AND collection='tickets' AND id=?",
                (connection_id, data["ticket_id"]),
            ).fetchone()
            if not ticket or json.loads(ticket["body"])["status"] != "open":
                raise ConflictError("The ticket is missing or already closed")
            output = {**json.loads(ticket["body"]), "verdict": data["verdict"], "status": "closed"}
            put_record(db, connection_id, "tickets", data["ticket_id"], output, ticket["version"])
        elif operation == "shipment.decision":
            if data["decision"] not in {"hold", "release"}:
                raise ValueError("Select hold or release")
            pallet = str(data["pallet_id"])
            old = db.execute(
                "SELECT version FROM app_records WHERE connection_id=? "
                "AND collection='pallets' AND id=?",
                (connection_id, pallet),
            ).fetchone()
            identifier = "INS-" + uuid.uuid4().hex[:10].upper()
            output = {
                **data,
                "instruction_id": identifier,
                "status": "held" if data["decision"] == "hold" else "released",
            }
            put_record(db, connection_id, "instructions", identifier, output, 0)
            put_record(db, connection_id, "pallets", pallet, output, old[0] if old else 0)
        elif operation == "stock.release":

            def read_record(collection: str, identifier: str) -> sqlite3.Row:
                record = db.execute(
                    "SELECT * FROM app_records WHERE connection_id=? AND collection=? AND id=?",
                    (connection_id, collection, identifier),
                ).fetchone()
                if not record:
                    raise ValueError("Record not found")
                assert isinstance(record, sqlite3.Row)
                return record

            rid = str(data["reservation_id"])
            reserved = read_record("reservations", rid)
            output = json.loads(reserved["body"])
            if output["status"] == "reserved":
                item = read_record("inventory", output["sku"])
                inventory = json.loads(item["body"])
                inventory["quantity"] += output["quantity"]
                put_record(
                    db, connection_id, "inventory", output["sku"], inventory, item["version"]
                )
                output["status"] = "released"
                put_record(db, connection_id, "reservations", rid, output, reserved["version"])
        elif operation in {"stock.check", "stock.reserve"}:
            sku = str(data["sku"])
            quantity = data["quantity"]
            if type(quantity) is not int or quantity <= 0:
                raise ValueError("Quantity must be a positive integer")
            row = db.execute(
                (
                    "SELECT * FROM app_records WHERE connection_id=? AND collection='inventor"
                    "y' AND id=?"
                ),
                (connection_id, sku),
            ).fetchone()
            stock: dict[str, Any] = json.loads(row["body"]) if row else {"sku": sku, "quantity": 0}
            available = int(stock.get("quantity", 0)) >= quantity
            if operation == "stock.check":
                output = {"sku": sku, "available": available, "quantity": stock.get("quantity", 0)}
            else:
                if not available:
                    raise ValueError("Insufficient inventory for reservation")
                stock["quantity"] -= quantity
                put_record(db, connection_id, "inventory", sku, stock, row["version"])
                reservation = "RSV-" + uuid.uuid4().hex[:10].upper()
                output = {
                    "reservation_id": reservation,
                    "sku": sku,
                    "quantity": quantity,
                    "order_id": data["order_id"],
                    "status": "reserved",
                }
                put_record(db, connection_id, "reservations", reservation, output, 0)
        else:
            mapping = {
                "order.create": ("orders", "order_id", "ORD", "created"),
                "ticket.create": ("tickets", "ticket_id", "TKT", "open"),
                "shipment.create": ("shipments", "shipment_id", "SHP", "created"),
                "shipment.change": ("instructions", "instruction_id", "INS", "approved"),
                "notification.send": (
                    "notifications",
                    "notification_id",
                    "MSG",
                    "recorded_locally",
                ),
                "invoice.register": ("invoices", "invoice_id", "INV", "registered"),
            }
            if operation not in mapping:
                raise ValueError("Unknown local application operation")
            collection, id_field, prefix, status = mapping[operation]
            identifier = str(data.get(id_field) or prefix + "-" + uuid.uuid4().hex[:10].upper())
            output = {**data, id_field: identifier, "status": status}
            if operation == "ticket.create":
                output["url"] = "#applications"
            put_record(db, connection_id, collection, identifier, output, 0)
        db.execute(
            "INSERT INTO action_receipts VALUES(?,?,?,?)",
            (key, request_hash, bounded_json(output), time.time()),
        )
        return output


@dataclass
class ActionResult:
    state: str
    output: Any = None
    error: str = ""
    ambiguous: bool = False


class Actions:
    def __init__(self, store: BusinessStore) -> None:
        self.store = store
        self.client = httpx.AsyncClient(follow_redirects=False, trust_env=False)

    async def execute(
        self, connection: dict[str, Any], request: dict[str, Any], key: str
    ) -> ActionResult:
        if connection["kind"] == "local":
            try:
                return ActionResult(
                    "completed",
                    await asyncio.to_thread(local_action, self.store, connection, request, key),
                )
            except (ValueError, ConflictError, KeyError, TypeError) as exc:
                return ActionResult("failed", error=str(exc))
        body = bounded_json(request.get("payload", {})).encode()
        headers = {
            "Content-Type": "application/json",
            "Idempotency-Key": key,
            "X-Delivery-ID": key,
            "X-Payload-SHA256": digest(body),
            "Accept": "application/json",
        }
        for name, header in [("token_env", "Authorization")]:
            variable = connection.get(name, "")
            if variable:
                secret = os.environ.get(variable)
                if not secret:
                    return ActionResult(
                        "failed", error="Missing secret environment variable: " + variable
                    )
                headers[header] = "Bearer " + secret
        signing = connection.get("signing_secret_env", "")
        if signing:
            secret = os.environ.get(signing)
            if not secret:
                return ActionResult(
                    "failed", error="Missing secret environment variable: " + signing
                )
            timestamp = str(int(time.time()))
            headers["X-Engine-Timestamp"] = timestamp
            headers["X-Engine-Signature"] = hmac.new(
                secret.encode(), timestamp.encode() + b"." + body, hashlib.sha256
            ).hexdigest()
        if connection["profile"] == "github":
            headers["Accept"] = "application/vnd.github+json"
            headers["X-GitHub-Api-Version"] = "2022-11-28"
        if request["operation"] == "records.put":
            headers["If-Match"] = '"' + str(request["inputs"]["expected_version"]) + '"'
        uncertain = "retry" if request["safe"] else "uncertain"
        try:
            async with self.client.stream(
                request["method"],
                request["url"],
                content=body if request["method"] != "GET" else None,
                headers=headers,
                timeout=connection.get("timeout_seconds", 5),
            ) as response:
                result = bytearray()
                async for chunk in response.aiter_bytes():
                    if len(result) + len(chunk) > 256 * 1024:
                        raise ValueError("Application response exceeds 256 KiB")
                    result.extend(chunk)
                if 200 <= response.status_code < 300:
                    try:
                        output = json.loads(result) if result else {}
                    except ValueError:
                        output = {"text": result.decode("utf-8", errors="replace")}
                    expected = {
                        "review.open": "open",
                        "review.close": "closed",
                        "review.pallet": "held"
                        if request["inputs"].get("decision") == "hold"
                        else "released",
                    }
                    if request["operation"] in expected and (
                        not isinstance(output, dict)
                        or output.get("delivery_id") != key
                        or output.get("status") != expected[request["operation"]]
                        or any(output.get(k) != v for k, v in request["inputs"].items())
                    ):
                        return ActionResult(
                            "uncertain",
                            error="Missing or mismatched review receipt",
                            ambiguous=True,
                        )
                    if connection["profile"] == "github" and isinstance(output, dict):
                        output = {
                            **output,
                            "ticket_id": output.get("number"),
                            "url": output.get("html_url"),
                            "status": output.get("state"),
                        }
                    return ActionResult("completed", output)
                if response.status_code == 429:
                    return ActionResult("retry", error="Application rate limit")
                if response.status_code >= 500 or response.status_code == 408:
                    return ActionResult(
                        uncertain,
                        error=f"HTTP {response.status_code}; application outcome unavailable",
                        ambiguous=True,
                    )
                return ActionResult(
                    "failed", error=f"Application rejected operation: HTTP {response.status_code}"
                )
        except (httpx.ConnectError, httpx.ConnectTimeout, httpx.PoolTimeout):
            return ActionResult("retry", error="Application connection unavailable")
        except (httpx.HTTPError, ValueError) as exc:
            return ActionResult(
                uncertain,
                error=f"Application response unavailable: {type(exc).__name__}",
                ambiguous=True,
            )

    async def close(self) -> None:
        await self.client.aclose()


class ApplicationConnector:
    """Dispatch only private, journal-created application requests."""

    def __init__(self, store: BusinessStore):
        self.actions = Actions(store)

    async def send(self, delivery: dict[str, Any], config: Destination) -> Outcome:
        payload = json.loads(delivery["payload"])
        result = await self.actions.execute(
            payload["connection"], payload["request"], payload["key"]
        )
        try:
            bounded_json(result.output)
        except ValueError:
            return Outcome("uncertain", "Invalid application response", ambiguous=True)
        return Outcome(
            "succeeded" if result.state == "completed" else result.state,
            result.error,
            receipt={"output": result.output},
            ambiguous=result.ambiguous,
        )

    async def close(self) -> None:
        await self.actions.close()
