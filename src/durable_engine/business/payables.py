"""Receiving records and invoice controls inside the journal's write transaction."""

from __future__ import annotations

import json
import sqlite3
import time
import unicodedata
from collections import Counter
from decimal import Decimal, InvalidOperation
from typing import Any

from pydantic import BaseModel, ConfigDict, Field

from durable_engine.business import events
from durable_engine.durable.rules import bounded_json
from durable_engine.durable.store import ConflictError, Journal

SCHEMA = """
CREATE TABLE IF NOT EXISTS goods_receipts (
 id TEXT PRIMARY KEY, po_number TEXT NOT NULL REFERENCES purchase_orders(id),
 body TEXT NOT NULL, actor TEXT NOT NULL, created REAL NOT NULL,
 void_reason TEXT, void_actor TEXT, voided REAL);
CREATE INDEX IF NOT EXISTS receipts_by_order ON goods_receipts(po_number);
CREATE TABLE IF NOT EXISTS document_submissions (
 document_id TEXT PRIMARY KEY REFERENCES documents(id), series TEXT NOT NULL,
 original TEXT NOT NULL, original_available INTEGER NOT NULL,
 invoice_key TEXT, po_number TEXT);
CREATE INDEX IF NOT EXISTS submission_series ON document_submissions(series);
CREATE INDEX IF NOT EXISTS invoice_numbers ON document_submissions(invoice_key);
CREATE INDEX IF NOT EXISTS billed_orders ON document_submissions(po_number);
CREATE INDEX IF NOT EXISTS submission_files ON documents(partner_id,sha256);
"""


class ReceivedItem(BaseModel):
    model_config = ConfigDict(extra="forbid")
    sku: str = Field(min_length=1, max_length=100)
    quantity: int = Field(strict=True, gt=0, le=1000000)


class GoodsReceipt(BaseModel):
    model_config = ConfigDict(extra="forbid")
    id: str = Field(pattern=r"^[A-Za-z0-9][A-Za-z0-9_.-]{0,99}$")
    po_number: str = Field(min_length=1, max_length=100)
    partner_id: str = Field(min_length=1, max_length=100)
    items: list[ReceivedItem] = Field(min_length=1, max_length=100)
    note: str = Field(default="", max_length=1000)


def invoice_key(value: Any) -> str:
    if not isinstance(value, str):
        return ""
    return "".join(unicodedata.normalize("NFKC", value).casefold().split())


def snapshot(db: sqlite3.Connection, row: sqlite3.Row, *, legacy: bool = False) -> None:
    invoice = json.loads(row["validation"]).get("profile", "invoice") == "invoice"
    fields = json.loads(row["extracted"])
    number = invoice_key(fields.get("invoice_number")) if invoice else None
    po = str(fields.get("po_number", "")) if invoice else None
    # A request groups replacements, even if the supplier corrected the reference.
    series = bounded_json(
        [
            row["partner_id"],
            row["case_id"],
            row["request_id"] or ([po, number] if number else row["id"]),
        ]
    )
    db.execute(
        "INSERT INTO document_submissions VALUES(?,?,?,?,?,?)",
        (
            row["id"],
            series,
            row["extracted"],
            int(not legacy or row["state"] == "needs_review"),
            number,
            po,
        ),
    )


def migrate(db: sqlite3.Connection) -> None:
    if db.execute("SELECT 1 FROM business_meta WHERE key='submission_snapshots'").fetchone():
        return
    for row in db.execute(
        "SELECT * FROM documents WHERE id NOT IN (SELECT document_id FROM document_submissions)"
    ):
        snapshot(db, row, legacy=True)
    db.execute("INSERT INTO business_meta VALUES('submission_snapshots','1')")


def billed(db: sqlite3.Connection, po: str) -> bool:
    return (
        db.execute(
            """SELECT 1 FROM document_submissions s JOIN documents d ON d.id=s.document_id
        WHERE s.po_number=? AND d.state='approved' LIMIT 1""",
            (po,),
        ).fetchone()
        is not None
    )


def receiving(db: sqlite3.Connection, po: dict[str, Any]) -> dict[str, Any]:
    rows = db.execute(
        "SELECT * FROM goods_receipts WHERE po_number=? ORDER BY created,id", (po["id"],)
    )
    totals: Counter[str] = Counter()
    receipts = []
    for row in rows:
        record = dict(row)
        body = json.loads(record.pop("body"))
        receipts.append({**body, **record})
        if not row["voided"]:
            totals.update({i["sku"]: i["quantity"] for i in body["items"]})
    lines = [
        {
            "sku": i["sku"],
            "ordered": i["quantity"],
            "received": totals[i["sku"]],
            "remaining": i["quantity"] - totals[i["sku"]],
        }
        for i in po["items"]
    ]
    status = (
        "received"
        if all(not line["remaining"] for line in lines)
        else "partial"
        if totals
        else "awaiting"
    )
    return {
        "po_number": po["id"],
        "partner_id": po["partner_id"],
        "status": status,
        "billed": billed(db, po["id"]),
        "items": lines,
        "receipts": receipts,
    }


def get_receiving(db: sqlite3.Connection, po_number: str) -> dict[str, Any]:
    row = db.execute("SELECT body FROM purchase_orders WHERE id=?", (po_number,)).fetchone()
    if not row:
        raise KeyError("Purchase order not found")
    return receiving(db, json.loads(row[0]))


def receive(
    db: sqlite3.Connection, body: Any, actor: str, *, sample: bool = False
) -> dict[str, Any]:
    receipt = GoodsReceipt.model_validate(body)
    data = receipt.model_dump()
    prior = db.execute("SELECT body FROM goods_receipts WHERE id=?", (receipt.id,)).fetchone()
    if prior:
        if json.loads(prior[0]) != data:
            raise ConflictError("Receipt ID already used with different details")
        return {"duplicate": True, **get_receiving(db, receipt.po_number)}
    order = get_receiving(db, receipt.po_number)
    if receipt.partner_id != order["partner_id"]:
        raise ValueError("Supplier does not match this purchase order")
    if order["billed"]:
        raise ConflictError("An invoice has already been approved for this order")
    available = {i["sku"]: i["remaining"] for i in order["items"]}
    for line in receipt.items:
        if line.sku not in available:
            raise ValueError("Unknown or repeated SKU in receipt")
        if line.quantity > available.pop(line.sku):
            raise ValueError(f"Received quantity exceeds the remaining order for {line.sku}")
    db.execute(
        "INSERT INTO goods_receipts(id,po_number,body,actor,created) VALUES(?,?,?,?,?)",
        (receipt.id, receipt.po_number, bounded_json(data), actor, time.time()),
    )
    Journal.audit(db, "goods.received", receipt.id, {**data, "actor": actor})
    if not sample:
        events.emit(db, "goods.received", {**data, "actor": actor})
    return {"duplicate": False, **get_receiving(db, receipt.po_number)}


def void(db: sqlite3.Connection, identifier: str, reason: str, actor: str) -> dict[str, Any]:
    if not isinstance(reason, str) or not 1 <= len(reason.strip()) <= 1000:
        raise ValueError("A correction reason is required")
    row = db.execute("SELECT * FROM goods_receipts WHERE id=?", (identifier,)).fetchone()
    if not row:
        raise KeyError("Receipt not found")
    if row["voided"] or billed(db, row["po_number"]):
        raise ConflictError("Cannot void a cancelled receipt or change a billed order")
    db.execute(
        "UPDATE goods_receipts SET voided=?,void_reason=?,void_actor=? WHERE id=?",
        (time.time(), reason, actor, identifier),
    )
    data = {"id": identifier, "po_number": row["po_number"], "actor": actor, "reason": reason}
    Journal.audit(db, "goods.receipt_voided", identifier, data)
    events.emit(db, "goods.receipt_voided", data)
    return get_receiving(db, row["po_number"])


def match(db: sqlite3.Connection, po: dict[str, Any], invoice: Any, report: dict[str, Any]) -> None:
    received = receiving(db, po)
    quantities = {line["sku"]: line["received"] for line in received["items"]}
    expected = {i["sku"]: i for i in po["items"]}
    actual = {i.sku: i for i in invoice.items}
    lines = []
    for sku in sorted(expected.keys() | actual.keys()):
        item = expected.get(sku, {})
        billed_item = actual.get(sku)
        ordered = item.get("quantity", 0)
        arrived = quantities.get(sku, 0)
        invoiced = billed_item.quantity if billed_item else 0
        price = billed_item.unit_price if billed_item else None
        lines.append(
            {
                "sku": sku,
                "ordered": ordered,
                "received": arrived,
                "invoiced": invoiced,
                "po_price": item.get("unit_price"),
                "invoice_price": str(price) if price is not None else None,
                "matched": ordered == arrived == invoiced and price == Decimal(item["unit_price"]),
            }
        )
    ids = [r["id"] for r in received["receipts"] if not r["voided"]]
    report["three_way"] = {"status": received["status"], "receipt_ids": ids, "lines": lines}
    if not ids:
        report["errors"].append("No goods receipt recorded for this order")
    elif received["status"] != "received":
        report["errors"].append("Some ordered items have not been received in full")


def duplicates(
    db: sqlite3.Connection,
    fields: dict[str, Any],
    partner: str,
    report: dict[str, Any],
    identifier: str = "",
    file_hash: str = "",
) -> None:
    number = invoice_key(fields.get("invoice_number"))
    po = str(fields.get("po_number", ""))
    if not number:
        report["errors"].append("Invoice number is required")
    # Older pending uploads take precedence. An approved document always takes priority.
    rows = db.execute(
        """
        WITH candidates(id) AS (
            SELECT document_id FROM document_submissions
            WHERE invoice_key=:number AND :number<>''
            UNION SELECT id FROM documents
            WHERE partner_id=:partner AND sha256=:hash AND :hash<>''
            UNION SELECT document_id FROM document_submissions
            WHERE po_number=:po AND :po<>''
        )
        SELECT d.id,d.state,d.sha256,s.invoice_key,s.po_number
        FROM candidates c JOIN documents d ON c.id=d.id
        JOIN document_submissions s ON s.document_id=d.id
        WHERE d.partner_id=:partner AND d.id<>:id AND s.invoice_key IS NOT NULL
          AND (d.state='approved' OR (
            d.state='needs_review'
            AND ((s.invoice_key=:number AND :number<>'') OR d.sha256=:hash)
            AND d.rowid < COALESCE((SELECT rowid FROM documents WHERE id=:id),9223372036854775807)
          ))
        ORDER BY d.state,d.rowid LIMIT 10
        """,
        {"number": number, "hash": file_hash, "partner": partner, "po": po, "id": identifier},
    )
    matches = []
    for row in rows:
        reasons = []
        if file_hash and row["sha256"] == file_hash:
            reasons.append("identical file")
        if number and row["invoice_key"] == number:
            reasons.append("same supplier and invoice number")
        if row["state"] == "approved" and row["po_number"] == po:
            reasons.append("order already billed")
        matches.append({"document_id": row["id"], "state": row["state"], "reasons": reasons})
    report["duplicates"] = matches
    if matches:
        report["errors"].append(
            "Possible duplicate invoice. Resolve the earlier submission before approval."
        )


def check_registration(db: sqlite3.Connection, data: dict[str, Any]) -> None:
    row = db.execute(
        """SELECT extracted FROM documents d JOIN document_submissions s
      ON s.document_id=d.id WHERE d.id=? AND d.state='approved' AND s.invoice_key IS NOT NULL""",
        (data.get("document_id"),),
    ).fetchone()
    if not row:
        raise ValueError("Register an approved invoice document")
    source = json.loads(row["extracted"])
    try:
        amount = Decimal(str(data.get("amount")))
    except InvalidOperation as exc:
        raise ValueError("Invalid registration amount") from exc
    if (
        source["invoice_number"] != data.get("invoice_number")
        or source["po_number"] != data.get("po_number")
        or Decimal(str(source["total"])) != amount
    ):
        raise ValueError("Registration differs from the approved invoice")
    if db.execute(
        """SELECT 1 FROM app_records WHERE collection='invoices'
       AND json_extract(body,'$.document_id')=?""",
        (data["document_id"],),
    ).fetchone():
        raise ConflictError("Invoice already registered")
