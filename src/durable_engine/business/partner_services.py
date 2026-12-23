"""Partner mail routing and opt-in verification of supplier GST registrations."""

from __future__ import annotations

import os
import re
import sqlite3
import time
from typing import Any
from urllib.parse import quote

import httpx
from pydantic import BaseModel, ConfigDict, Field, model_validator

from durable_engine.durable.store import ConflictError, Journal

SCHEMA = """
CREATE TABLE IF NOT EXISTS partner_services(
 partner_id TEXT PRIMARY KEY, email TEXT NOT NULL, receive_email INTEGER NOT NULL,
 send_decisions INTEGER NOT NULL,gstin TEXT NOT NULL,version INTEGER NOT NULL);
CREATE UNIQUE INDEX IF NOT EXISTS inbound_address ON partner_services(email)
 WHERE receive_email=1;
CREATE TABLE IF NOT EXISTS gst_registrations(
 entity TEXT NOT NULL, gstin TEXT NOT NULL, status TEXT NOT NULL, legal_name TEXT NOT NULL,
 checked REAL NOT NULL, PRIMARY KEY(entity,gstin));
"""

EMAIL = re.compile(r"[A-Za-z0-9_+%.-]+@[A-Za-z0-9-]+(?:\.[A-Za-z0-9-]+)+")
DIGITS = "0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZ"


def valid_gstin(value: str) -> bool:
    """Standard PAN-based GSTIN with a base-36 check character."""
    if not re.fullmatch(r"[0-9]{2}[A-Z]{5}[0-9]{4}[A-Z][1-9A-Z]Z[0-9A-Z]", value):
        return False
    total = 0
    for i, c in enumerate(value[:-1]):
        n = DIGITS.index(c) * (1 + i % 2)
        total += n // 36 + n % 36
    return DIGITS[-total % 36] == value[-1]


class PartnerServices(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True, str_strip_whitespace=True)
    partner_id: str = Field(min_length=1, max_length=100)
    email: str = Field(default="", max_length=254)
    receive_email: bool = False
    send_decisions: bool = False
    gstin: str = Field(default="", max_length=15)
    version: int = Field(ge=0)

    @model_validator(mode="after")
    def validate_settings(self) -> PartnerServices:
        self.email = self.email.lower()
        self.gstin = self.gstin.upper()
        if (self.email or self.receive_email or self.send_decisions) and not EMAIL.fullmatch(
            self.email
        ):
            raise ValueError("Enter a single supplier email address")
        if self.gstin and not valid_gstin(self.gstin):
            raise ValueError("Check the 15-character supplier GSTIN and its check digit")
        return self


def settings(db: sqlite3.Connection, partner: str) -> dict[str, Any]:
    row = db.execute("SELECT * FROM partner_services WHERE partner_id=?", (partner,)).fetchone()
    if not row:
        return {}
    return {
        **dict(row),
        "receive_email": bool(row["receive_email"]),
        "send_decisions": bool(row["send_decisions"]),
    }


def save(db: sqlite3.Connection, body: dict[str, Any], actor: str) -> dict[str, Any]:
    item = PartnerServices.model_validate(body)
    old = settings(db, item.partner_id)
    if item.version != old.get("version", 0):
        raise ConflictError("Partner settings changed. Reopen the settings.")
    try:
        db.execute(
            """INSERT INTO partner_services VALUES(?,?,?,?,?,?)
          ON CONFLICT(partner_id) DO UPDATE SET email=excluded.email,
          receive_email=excluded.receive_email,send_decisions=excluded.send_decisions,
          gstin=excluded.gstin,version=excluded.version""",
            (
                item.partner_id,
                item.email,
                item.receive_email,
                item.send_decisions,
                item.gstin,
                item.version + 1,
            ),
        )
    except sqlite3.IntegrityError as exc:
        raise ConflictError("This inbound address already belongs to another partner") from exc
    if old and (old["email"] != item.email or not item.send_decisions):
        db.execute(
            """UPDATE decision_mail SET state='cancelled',error='Partner settings changed'
          WHERE partner_id=? AND state IN ('queued','failed')""",
            (item.partner_id,),
        )
    Journal.audit(
        db,
        "partner.services_updated",
        item.partner_id,
        {
            "actor": actor,
            "version": item.version + 1,
            "receive_email": item.receive_email,
            "send_decisions": item.send_decisions,
            "gst_required": bool(item.gstin),
        },
    )
    return settings(db, item.partner_id)


def credentials() -> tuple[str, str]:
    return os.getenv("DURABLE_GST_ENTITY", "").strip(), os.getenv("DURABLE_GST_TOKEN", "").strip()


def registration(db: sqlite3.Connection, gstin: str) -> dict[str, Any]:
    entity, token = credentials()
    if not entity or not token:
        return {"state": "unconfigured"}
    row = db.execute(
        "SELECT * FROM gst_registrations WHERE entity=? AND gstin=?", (entity, gstin)
    ).fetchone()
    if not row:
        return {"state": "pending"}
    fresh = time.time() - row["checked"] < (60 if row["status"] == "unavailable" else 86400)
    return {
        "state": row["status"] if fresh else "stale",
        "legal_name": row["legal_name"],
        "checked": row["checked"],
    }


def lookup(gstin: str, entity: str, token: str) -> tuple[str, str]:
    """Send just the configured identifier. A provider error never establishes trust."""
    url = (
        "https://api.clear.in/gst/api/v0.2/taxable_entities/"
        + quote(entity, safe="")
        + "/gstin_verification"
    )
    try:
        with httpx.Client(timeout=6, trust_env=False, follow_redirects=False) as client:
            response = client.get(
                url, params={"gstin": gstin}, headers={"X-Cleartax-Auth-Token": token}
            )
            response.raise_for_status()
            record = response.json()
        if isinstance(record, dict) and isinstance(record.get("data"), dict):
            record = record["data"]
        if isinstance(record, dict) and record.get("gstin") == gstin:
            name = record.get("lgnm")
            status = record.get("sts")
            if (
                isinstance(name, str)
                and name.strip()
                and isinstance(status, str)
                and status.strip()
            ):
                return ("verified" if status.strip().lower() == "active" else "inactive"), name[
                    :256
                ]
    except (httpx.HTTPError, ValueError, UnicodeError):
        pass
    return "unavailable", ""


def refresh(journal: Journal, partner: str, *, force: bool = False) -> None:
    entity, token = credentials()
    if not entity or not token:
        return
    with journal.lock:
        gstin = settings(journal.db, partner).get("gstin")
        if not gstin:
            return
        if not force and registration(journal.db, gstin)["state"] not in {"pending", "stale"}:
            return
    started = time.time()
    status, name = lookup(gstin, entity, token)
    with journal.transaction() as db:
        db.execute(
            """INSERT INTO gst_registrations VALUES (?,?,?,?,?)
          ON CONFLICT(entity,gstin) DO UPDATE SET status=excluded.status,
          legal_name=excluded.legal_name,checked=excluded.checked
          WHERE excluded.checked>=gst_registrations.checked""",
            (entity, gstin, status, name, started),
        )
        Journal.audit(db, "gst.checked", partner, {"gstin": gstin, "state": status})


def check(
    db: sqlite3.Connection, partner: str, fields: dict[str, Any], report: dict[str, Any]
) -> None:
    expected = settings(db, partner).get("gstin", "")
    supplied = str(fields.get("supplier_gstin", fields.get("gstin", ""))).strip().upper()
    if not supplied and not expected:
        return
    info: dict[str, Any] = {"required": bool(expected), "gstin": supplied[:32]}
    if not supplied:
        info["state"] = "missing"
    elif not valid_gstin(supplied):
        info["state"] = "invalid"
    elif not expected:
        info["state"] = "format_only"
    elif supplied != expected:
        info["state"] = "mismatch"
    else:
        info.update(registration(db, expected))
    state = info["state"]
    info["message"] = {
        "missing": "Enter the supplier GSTIN printed on the invoice.",
        "invalid": "Supplier GSTIN format or check digit is invalid.",
        "format_only": "Format and check digit passed. No supplier registration is configured.",
        "mismatch": "GSTIN does not match the registered supplier.",
        "verified": "Supplier GSTIN matches an active registration.",
        "inactive": "The supplier GST registration is not active.",
        "pending": "Check the supplier GST registration before approval.",
        "stale": "Registration check expired. Recheck before approval.",
        "unconfigured": "ClearTax credentials are required for this supplier.",
        "unavailable": "Could not confirm the GST registration. Recheck before approval.",
    }[state]
    if state not in {"verified", "format_only"}:
        report["errors"].append(info["message"])
        report["valid"] = False
    report["gst"] = info
