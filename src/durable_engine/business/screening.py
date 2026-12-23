"""Explainable review signals derived from the original upload and approved history."""

from __future__ import annotations

import json
import re
import sqlite3
from decimal import Decimal, InvalidOperation
from statistics import median
from typing import Any

from durable_engine.business import authenticity, partner_services, payables

ACCOUNT = re.compile(
    r"""(?im)^[ \t"]*(?:iban|bank[ _-]*account|account[ _-]*(?:no|number)|a/c)"""
    r"""(?:[ _-]*(?:no\.?|number))?[" \t]*[:=]"""
    r"""[" \t]*([A-Z0-9][A-Z0-9 -]{5,42})"""
)
REDIRECT = re.compile(
    r"(?i)\b(?:new|changed?|updated?|different|replace|revised)\b"
    r".{0,26}\b(?:bank(?:ing)? (?:details|account|instructions)|iban"
    r"|payment (?:instructions|details)|remittance details)\b"
)


def accounts(raw: str) -> set[str]:
    return {
        re.sub("[ -]", "", x.upper()) for x in ACCOUNT.findall(raw) if any(c.isdigit() for c in x)
    }


def amount(value: Any) -> Decimal | None:
    try:
        number = Decimal(str(value))
        if number.is_finite() and 0 < number <= 1000000000:
            return number
    except InvalidOperation:
        pass
    return None


def similar_key(number: str) -> str:
    return "".join(c for c in number if c.isalnum())


def apply(
    db: sqlite3.Connection,
    report: dict[str, Any],
    fields: dict[str, Any],
    partner: str,
    digest: str,
    raw: str,
    signature: dict[str, Any],
    ai: dict[str, Any] | None = None,
    original: dict[str, Any] | None = None,
) -> None:
    auth = authenticity.assess(db, partner, signature)
    report["authenticity"] = auth
    signals: list[dict[str, Any]] = []

    def flag(code: str, points: int, message: str) -> None:
        signals.append({"code": code, "points": points, "message": message})

    if auth["blocked"]:
        report["errors"].append(auth["message"])
        report["valid"] = False
        flag("signature", 100, auth["message"])
    if db.execute(
        "SELECT 1 FROM documents WHERE sha256=? AND partner_id<>? LIMIT 1", (digest, partner)
    ).fetchone():
        flag(
            "shared_file",
            75,
            "The same file was submitted under another partner. Confirm its origin.",
        )
    if report["profile"] == "invoice":
        partner_services.check(db, partner, fields, report)
        if report.get("gst", {}).get("state") in {"inactive", "mismatch"}:
            flag("gst_registration", 75, "Confirm the supplier GST registration before proceeding.")
        report["ai"] = ai or {"state": "standard", "suggestions": []}
        if report.get("duplicates"):
            flag("duplicate", 80, "This submission overlaps an existing invoice or billed order.")
        if fields.get("supplier_id") and fields["supplier_id"] != partner:
            flag("supplier", 70, "The invoice identifies a different supplier.")
        if report.get("line_total") != report.get("invoice_total"):
            flag("arithmetic", 40, "The invoice total differs from the sum of the items.")
        if REDIRECT.search(raw):
            flag(
                "redirect",
                75,
                "Changed payment details mentioned. Call a known supplier contact.",
            )
        original = original or fields
        current = accounts(raw)
        prior = db.execute(
            """SELECT d.extracted,d.raw_text,s.invoice_key FROM documents d
              JOIN document_submissions s ON s.document_id=d.id
              WHERE d.partner_id=? AND d.state='approved' AND s.invoice_key IS NOT NULL
              ORDER BY d.updated DESC LIMIT 20""",
            (partner,),
        ).fetchall()
        previous: set[str] = set()
        totals = []
        numbers = {payables.invoice_key(f.get("invoice_number")) for f in (fields, original)}
        total = amount(fields.get("total"))
        near = False
        for row in prior:
            if current and not previous:
                previous = accounts(row["raw_text"])
            old = json.loads(row["extracted"])
            old_total = amount(old.get("total"))
            if old_total and old.get("currency") == fields.get("currency"):
                totals.append(old_total)
                if total == old_total and any(
                    number != row["invoice_key"]
                    and similar_key(number)
                    and similar_key(number) == similar_key(row["invoice_key"])
                    for number in numbers
                ):
                    near = True
        if near:
            flag(
                "near_duplicate",
                75,
                "Previous invoice with same amount and number except punctuation.",
            )
        if current and previous and current != previous:
            flag(
                "account_change",
                80,
                "Bank details differ from recent approved details. Verify independently.",
            )
        if total and len(totals) >= 3 and total > 3 * median(totals):
            flag(
                "unusual_amount",
                70,
                "Total exceeds three times the supplier’s recent median in this currency.",
            )
    score = min(100, sum(s["points"] for s in signals))
    report["risk"] = {
        "score": score,
        "level": "high" if score >= 70 else "medium" if score else "low",
        "signals": signals,
        "requires_acknowledgement": score >= 70,
    }


def refresh(
    db: sqlite3.Connection,
    row: sqlite3.Row,
    report: dict[str, Any],
    fields: dict[str, Any],
    signature: dict[str, Any] | None = None,
) -> None:
    saved = json.loads(row["validation"])
    evidence = (
        signature
        or saved.get("authenticity")
        or {"integrity": "unchecked" if row["filename"].lower().endswith(".pdf") else "unsigned"}
    )
    apply(
        db,
        report,
        fields,
        row["partner_id"],
        row["sha256"],
        row["raw_text"],
        evidence,
        saved.get("ai"),
        json.loads(row["extracted"]),
    )
