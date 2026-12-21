"""Partner invoice intake, bounded extraction, purchase-order matching and review."""

from __future__ import annotations

import contextlib
import csv
import hashlib
import io
import json
import os
import re
import shutil
import sqlite3
import subprocess
import sys
import tempfile
import time
import uuid
from datetime import date
from decimal import Decimal, InvalidOperation
from pathlib import Path
from typing import Any

from pydantic import BaseModel, ConfigDict, Field, model_validator

from durable_engine.business.store import BusinessStore, timeline
from durable_engine.durable.rules import bounded_json
from durable_engine.durable.store import ConflictError


class Item(BaseModel):
    model_config = ConfigDict(extra="forbid")
    sku: str = Field(min_length=1, max_length=100)
    quantity: int = Field(gt=0, le=1000000)
    unit_price: Decimal = Field(ge=0, le=100000000)


class Invoice(BaseModel):
    model_config = ConfigDict(extra="forbid")
    invoice_number: str = Field(min_length=1, max_length=100)
    po_number: str = Field(min_length=1, max_length=100)
    supplier_id: str = Field(min_length=1, max_length=100)
    currency: str = Field(pattern=r"^[A-Z]{3}$")
    total: Decimal = Field(gt=0, le=1000000000)
    date: str = ""
    items: list[Item] = Field(min_length=1, max_length=100)

    @model_validator(mode="after")
    def unique_items(self) -> Invoice:
        if len({item.sku for item in self.items}) != len(self.items):
            raise ValueError("Aggregate duplicate SKU lines before submitting")
        return self


def money(value: Any) -> str:
    return str(
        Decimal(str(value).replace(",", "").replace("₹", "").strip()).quantize(Decimal(".01"))
    )


def parse_text(text: str) -> dict[str, Any]:
    fields = {}
    labels = {
        "invoice_number": r"invoice\s*(?:number|no\.?|#)",
        "po_number": r"(?:purchase\s*order|po)\s*(?:number|no\.?|#)?",
        "supplier_id": r"supplier(?:\s*id)?",
        "currency": r"currency",
        "total": r"(?:grand\s*)?total",
        "date": r"(?:invoice\s*)?date",
    }
    for key, label in labels.items():
        found = re.search(r"(?im)^\s*" + label + r"\s*[:=]\s*([^\r\n]+)", text)
        if found:
            fields[key] = found.group(1).strip()
    if "total" in fields:
        with contextlib.suppress(InvalidOperation):
            fields["total"] = money(fields["total"])
    items = []
    for line in text.splitlines():
        parts = [part.strip() for part in re.split(r"\s*\|\s*|\t|,", line)]
        if len(parts) == 3:
            try:
                if not parts[0] or not parts[1].isdigit():
                    continue
                items.append(
                    {"sku": parts[0], "quantity": int(parts[1]), "unit_price": money(parts[2])}
                )
            except InvalidOperation:
                continue
    fields["items"] = items
    return fields


def extract_file(path: Path, extension: str) -> dict[str, Any]:
    raw_text = ""
    method = "structured"
    if extension == ".json":
        data = json.loads(path.read_text(encoding="utf-8"))
        if not isinstance(data, dict):
            raise ValueError("Invoice JSON must be an object")
        raw_text = json.dumps(data, indent=2)[:65536]
    elif extension == ".csv":
        rows = list(csv.DictReader(io.StringIO(path.read_text(encoding="utf-8-sig"))))
        if not rows or len(rows) > 100:
            raise ValueError("Invoice CSV needs 1–100 line items")
        data = {
            key: rows[0].get(key, "")
            for key in ("invoice_number", "po_number", "supplier_id", "currency", "total", "date")
        }
        data["items"] = [
            {"sku": r["sku"], "quantity": int(r["quantity"]), "unit_price": money(r["unit_price"])}
            for r in rows
        ]
        raw_text = path.read_text(encoding="utf-8-sig")[:65536]
    else:
        method = "text-patterns"
        if extension == ".pdf":
            from pypdf import PdfReader

            reader = PdfReader(path)
            if reader.is_encrypted:
                raise ValueError("Encrypted PDFs must be unlocked before upload")
            if len(reader.pages) > 20:
                raise ValueError("PDF invoices are limited to 20 pages")
            pieces = []
            for page in reader.pages:
                pieces.append((page.extract_text() or "")[:65536])
                if sum(map(len, pieces)) > 65536:
                    break
            raw_text = "\n".join(pieces)[:65536]
            if not raw_text.strip():
                if not shutil.which("pdftoppm") or not shutil.which("tesseract"):
                    raise ValueError(
                        "Scanned PDF needs the optional Poppler/Tesseract tools, or manua"
                        "l field review"
                    )
                if len(reader.pages) > 3:
                    raise ValueError("Scanned PDF OCR is limited to three pages")
                with tempfile.TemporaryDirectory() as temporary:
                    prefix = str(Path(temporary) / "page")
                    subprocess.run(
                        ["pdftoppm", "-r", "140", "-png", str(path), prefix],
                        check=True,
                        capture_output=True,
                        timeout=15,
                    )
                    pieces = []
                    for image in sorted(Path(temporary).glob("*.png")):
                        result = subprocess.run(
                            ["tesseract", str(image), "stdout"],
                            check=True,
                            capture_output=True,
                            timeout=15,
                            env={**os.environ, "OMP_THREAD_LIMIT": "1"},
                        )
                        pieces.append(result.stdout.decode("utf-8", errors="replace")[:65536])
                    raw_text = "\n".join(pieces)[:65536]
                    method = "ocr-patterns"
        elif extension in {".png", ".jpg", ".jpeg"}:
            if not shutil.which("tesseract"):
                raise ValueError("Image OCR needs Tesseract, or manual field review")
            result = subprocess.run(
                ["tesseract", str(path), "stdout"],
                check=True,
                capture_output=True,
                timeout=15,
                env={**os.environ, "OMP_THREAD_LIMIT": "1"},
            )
            raw_text = result.stdout.decode("utf-8", errors="replace")[:65536]
            method = "ocr-patterns"
        else:
            raw_text = path.read_text(encoding="utf-8-sig")[:65536]
        data = parse_text(raw_text)
    bounded_json(data, 128 * 1024)
    return {"fields": data, "raw_text": raw_text, "method": method}


def extract_bounded(path: Path, extension: str) -> dict[str, Any]:
    try:
        process = subprocess.run(
            [
                sys.executable,
                "-m",
                "durable_engine.business.documents",
                "--extract",
                str(path),
                extension,
            ],
            capture_output=True,
            timeout=40,
            env={**os.environ, "OMP_THREAD_LIMIT": "1"},
        )
        if process.returncode or len(process.stdout) > 256 * 1024:
            raise ValueError("Document extraction could not complete within its limits")
        result = json.loads(process.stdout)
        if result.get("error"):
            raise ValueError(result["error"])
        return dict(result)
    except (ValueError, subprocess.SubprocessError, OSError) as exc:
        return {"fields": {}, "raw_text": "", "method": "manual-review", "error": str(exc)[:500]}


def match_invoice(data: dict[str, Any], po: dict[str, Any] | None, partner: str) -> dict[str, Any]:
    errors = []
    try:
        invoice = Invoice.model_validate(data)
    except ValueError as exc:
        return {"valid": False, "errors": [str(exc)], "matched_po": None}
    if invoice.supplier_id != partner:
        errors.append("Supplier does not match the submitting partner")
    line_total = sum((item.unit_price * item.quantity for item in invoice.items), Decimal(0))
    if abs(line_total - invoice.total) > Decimal(".01"):
        errors.append("Invoice total does not equal the line-item total")
    if po is None:
        errors.append("Purchase order was not found")
    else:
        if po["partner_id"] != partner:
            errors.append("Purchase order belongs to another partner")
        if invoice.currency != po["currency"]:
            errors.append("Currency does not match the purchase order")
        if abs(invoice.total - Decimal(str(po["total"]))) > Decimal(".01"):
            errors.append("Amount does not match the purchase order")
        expected = {
            item["sku"]: (int(item["quantity"]), Decimal(str(item["unit_price"])))
            for item in po["items"]
        }
        actual = {item.sku: (item.quantity, item.unit_price) for item in invoice.items}
        if expected != actual:
            errors.append("SKU, quantity or unit price does not match the purchase order")
    return {
        "valid": not errors,
        "errors": errors,
        "matched_po": invoice.po_number,
        "invoice_total": money(invoice.total),
        "line_total": money(line_total),
        "extraction_requires_human_review": True,
    }


def po_for(db: sqlite3.Connection, number: str) -> dict[str, Any] | None:
    row = db.execute("SELECT body FROM purchase_orders WHERE id=?", (number,)).fetchone()
    return json.loads(row[0]) if row else None


def save_po(store: BusinessStore, body: dict[str, Any], actor: str) -> dict[str, Any]:
    with store.journal.transaction() as db:
        return insert_po(db, body, actor)


def insert_po(db: sqlite3.Connection, body: dict[str, Any], actor: str) -> dict[str, Any]:
    from durable_engine.durable.store import Journal

    if not body.get("id") or not body.get("partner_id"):
        raise ValueError("Purchase order ID and partner are required")
    validated = Invoice.model_validate(
        {
            "invoice_number": "purchase-order",
            "po_number": body["id"],
            "supplier_id": body["partner_id"],
            "currency": body["currency"],
            "total": body["total"],
            "items": body["items"],
        }
    )
    if abs(
        sum((item.unit_price * item.quantity for item in validated.items), Decimal(0))
        - validated.total
    ) > Decimal(".01"):
        raise ValueError("Purchase-order total must equal its line items")
    result = {
        "id": validated.po_number,
        "partner_id": validated.supplier_id,
        "currency": validated.currency,
        "total": str(validated.total),
        "items": [item.model_dump(mode="json") for item in validated.items],
    }
    if db.execute("SELECT id FROM purchase_orders WHERE id=?", (body["id"],)).fetchone():
        raise ConflictError("Purchase orders are immutable; use a new reference for a revision")
    db.execute(
        "INSERT INTO purchase_orders VALUES(?,?,?,?)",
        (body["id"], body["partner_id"], bounded_json(result), time.time()),
    )
    Journal.audit(
        db,
        "purchase_order.created",
        body["id"],
        {"actor": actor, "partner_id": body["partner_id"]},
    )
    return result


def intake(
    store: BusinessStore,
    path: Path,
    filename: str,
    media_type: str,
    case_id: str,
    partner: str,
    request_id: str,
    actor: str,
) -> dict[str, Any]:
    extraction = extract_bounded(path, Path(filename).suffix.lower())
    identifier = uuid.uuid4().hex
    now = time.time()
    try:
        with store.journal.transaction() as db:
            case = db.execute("SELECT * FROM cases WHERE id=?", (case_id,)).fetchone()
            if not case:
                raise KeyError("Case not found")
            if case["partner_id"] != partner:
                raise PermissionError("Document partner does not match the case")
            if request_id:
                request = db.execute(
                    "SELECT * FROM document_requests WHERE id=?", (request_id,)
                ).fetchone()
                if not request or request["case_id"] != case_id or request["partner_id"] != partner:
                    raise ValueError("Document request does not match the case/partner")
                if request["state"] != "open":
                    raise ConflictError("Document request has already been fulfilled")
            total = db.execute("SELECT COALESCE(SUM(size),0) FROM documents").fetchone()[0]
            if total + path.stat().st_size > 100 * 1024 * 1024:
                raise ConflictError("Workspace document quota reached")
            data = extraction["fields"]
            validation = match_invoice(data, po_for(db, str(data.get("po_number", ""))), partner)
            if extraction.get("error"):
                validation["errors"].insert(0, extraction["error"])
            validation["method"] = extraction["method"]
            db.execute(
                "INSERT INTO documents(id,case_id,request_id,partner_id,filename,storage_name,"
                "sha256,size,media_type,state,extracted,raw_text,validation,actor,created,updated) "
                "VALUES(?,?,?,?,?,?,?,?,?,'needs_review',?,?,?,?,?,?)",
                (
                    identifier,
                    case_id,
                    request_id or None,
                    partner,
                    filename,
                    path.name,
                    hashlib.sha256(path.read_bytes()).hexdigest(),
                    path.stat().st_size,
                    media_type,
                    bounded_json(data),
                    extraction["raw_text"],
                    bounded_json(validation),
                    actor,
                    now,
                    now,
                ),
            )
            timeline(
                db,
                case_id,
                "document.received",
                {
                    "document_id": identifier,
                    "filename": filename,
                    "partner_id": partner,
                    "validation": validation,
                },
                actor,
            )
    except BaseException:
        path.unlink(missing_ok=True)
        raise
    return get_document(store, identifier)


def get_document(store: BusinessStore, identifier: str) -> dict[str, Any]:
    with store.journal.lock:
        row = store.journal.db.execute(
            "SELECT * FROM documents WHERE id=?", (identifier,)
        ).fetchone()
        if not row:
            raise KeyError("Document not found")
        return store.document_row(row)


def review(
    store: BusinessStore,
    identifier: str,
    data: dict[str, Any],
    decision: str,
    note: str,
    actor: str,
    version: int,
) -> dict[str, Any]:
    if decision not in {"approve", "reject"} or not note.strip():
        raise ValueError("A decision and review note are required")
    with store.journal.transaction() as db:
        row = db.execute("SELECT * FROM documents WHERE id=?", (identifier,)).fetchone()
        if not row:
            raise KeyError("Document not found")
        if row["state"] != "needs_review" or row["version"] != version:
            raise ConflictError("Document review has already changed")
        request = (
            db.execute(
                "SELECT * FROM document_requests WHERE id=?", (row["request_id"],)
            ).fetchone()
            if row["request_id"]
            else None
        )
        if request and request["state"] != "open":
            raise ConflictError("This request has already been fulfilled")
        validation = match_invoice(
            data, po_for(db, str(data.get("po_number", ""))), row["partner_id"]
        )
        if request and data.get("po_number") != request["po_number"]:
            validation["valid"] = False
            validation["errors"].append("Invoice does not match the requested purchase order")
        if decision == "approve" and not validation["valid"]:
            raise ValueError("; ".join(validation["errors"]))
        state = "approved" if decision == "approve" else "rejected"
        db.execute(
            (
                "UPDATE documents SET state=?,extracted=?,validation=?,note=?,version=version"
                "+1,updated=? WHERE id=?"
            ),
            (
                state,
                bounded_json(data),
                bounded_json(validation),
                note[:2000],
                time.time(),
                identifier,
            ),
        )
        timeline(
            db,
            row["case_id"],
            "document." + state,
            {"document_id": identifier, "note": note[:2000], "fields": data},
            actor,
        )
        if decision == "approve" and request:
            db.execute(
                "UPDATE document_requests SET state='fulfilled' WHERE id=?", (request["id"],)
            )
            step = db.execute(
                "SELECT * FROM workflow_steps WHERE run_id=? AND id=?",
                (request["run_id"], request["node_id"]),
            ).fetchone()
            store.finish_in(
                db, step, "completed", {"document_id": identifier, **data, "validation": validation}
            )
    return get_document(store, identifier)


def sample_pdf(po: dict[str, Any], example: dict[str, str]) -> bytes:
    """Render only the fictional starter order. Never fabricate a supplier's invoice."""
    ink = "0.08 0.16 0.22"
    teal = "0.01 0.36 0.34"
    commands = [
        f"{teal} rg 0 780 612 12 re f",
        "0.93 0.97 0.96 rg 44 445 524 32 re f",
        "0.80 0.86 0.86 rg 44 628 524 1 re f 44 122 524 1 re f",
    ]

    def label(
        x: int, y: int, text: str, size: int = 12, color: str = ink, font: str = "F1"
    ) -> None:
        value = text.replace("\\", "\\\\").replace("(", "\\(").replace(")", "\\)")
        commands.append(f"{color} rg BT /{font} {size} Tf {x} {y} Td ({value}) Tj ET")

    label(48, 728, "SAMPLE   /   SUPPLIER INVOICE", 10, teal, "F2")
    label(48, 679, example["supplier_name"], 26, ink, "F2")
    label(48, 592, f"Invoice number: {example['invoice_number']}", 14, ink, "F2")
    label(48, 564, f"PO number: {po['id']}")
    label(48, 540, f"Supplier ID: {po['partner_id']}")
    label(385, 564, f"Date: {date.today().isoformat()}")
    label(385, 540, f"Currency: {po['currency']}")
    label(58, 457, "PRODUCT CODE       |  QUANTITY    |    UNIT PRICE", 13, teal, "F3")
    for index, item in enumerate(po["items"]):
        line = f"{item['sku']:<19}|{item['quantity']:>10}    |{item['unit_price']:>14}"
        label(58, 418 - index * 31, line, 13, ink, "F3")
    label(48, 311, "INVOICE SUMMARY  /  " + po["currency"], 10, teal, "F2")
    label(48, 276, f"Total: {po['total']}", 24, teal, "F2")
    label(48, 88, "Fictional training document. No payment is due.", 11, ink, "F2")
    label(48, 66, "Use only with the example purchase order in Durable Engine.", 10)
    content = "\n".join(commands)
    objects = [
        b"<< /Type /Catalog /Pages 2 0 R >>",
        b"<< /Type /Pages /Kids [3 0 R] /Count 1 >>",
        b"<< /Type /Page /Parent 2 0 R /MediaBox [0 0 612 792] "
        b"/Resources << /Font << /F1 5 0 R /F2 6 0 R /F3 7 0 R >> >> /Contents 4 0 R >>",
        b"<< /Length "
        + str(len(content.encode())).encode()
        + b" >>\nstream\n"
        + content.encode()
        + b"\nendstream",
        b"<< /Type /Font /Subtype /Type1 /BaseFont /Helvetica >>",
        b"<< /Type /Font /Subtype /Type1 /BaseFont /Helvetica-Bold >>",
        b"<< /Type /Font /Subtype /Type1 /BaseFont /Courier >>",
    ]
    output = bytearray(b"%PDF-1.4\n")
    offsets = [0]
    for i, obj in enumerate(objects, 1):
        offsets.append(len(output))
        output.extend(f"{i} 0 obj\n".encode() + obj + b"\nendobj\n")
    start = len(output)
    output.extend(f"xref\n0 {len(objects) + 1}\n0000000000 65535 f \n".encode())
    for offset in offsets[1:]:
        output.extend(f"{offset:010d} 00000 n \n".encode())
    output.extend(
        f"trailer\n<< /Size {len(objects) + 1} /Root 1 0 R >>\nstartxref\n{start}\n%%EOF\n".encode()
    )
    return bytes(output)


if __name__ == "__main__":
    import resource

    resource.setrlimit(resource.RLIMIT_AS, (512 * 1024 * 1024, 512 * 1024 * 1024))
    resource.setrlimit(resource.RLIMIT_CPU, (15, 15))
    try:
        if len(sys.argv) != 4 or sys.argv[1] != "--extract":
            raise ValueError("Invalid extractor invocation")
        result = extract_file(Path(sys.argv[2]), sys.argv[3])
    except Exception as exc:
        result = {"error": f"{type(exc).__name__}: {str(exc)[:400]}"}
    print(json.dumps(result, ensure_ascii=False, allow_nan=False))
