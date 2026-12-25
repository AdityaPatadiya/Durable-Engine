"""Keep external posting attempts separate from local workflow registrations."""

from __future__ import annotations

import json
import sqlite3
import time
import uuid
from typing import Any

from pydantic import BaseModel, ConfigDict, Field

from durable_engine.business import erp
from durable_engine.business.store import timeline
from durable_engine.durable.store import ConflictError, Journal

SCHEMA = """
CREATE TABLE IF NOT EXISTS invoice_exports(
 id TEXT PRIMARY KEY, document_id TEXT NOT NULL REFERENCES documents(id),
 provider TEXT NOT NULL, digest TEXT NOT NULL, state TEXT NOT NULL,
 detail TEXT NOT NULL, actor TEXT NOT NULL, created REAL NOT NULL,updated REAL NOT NULL);
CREATE UNIQUE INDEX IF NOT EXISTS active_invoice_export ON invoice_exports(document_id)
 WHERE state IN ('sending','uncertain','sent');
CREATE INDEX IF NOT EXISTS export_history ON invoice_exports(document_id,created);
"""


class Send(erp.Export):
    digest: str = Field(pattern="^[a-f0-9]{64}$")


class Resolution(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True, str_strip_whitespace=True)
    posted: bool
    evidence: str = Field(min_length=1, max_length=300)


def document(db: sqlite3.Connection, identifier: str) -> sqlite3.Row:
    row: sqlite3.Row | None = db.execute(
        "SELECT * FROM documents WHERE id=?", (identifier,)
    ).fetchone()
    if not row:
        raise KeyError("Document not found")
    return row


def overview(db: sqlite3.Connection) -> dict[str, Any]:
    return {
        "destinations": {key: erp.target(key) for key in erp.NAMES},
        "invoices": [
            {
                "id": row["id"],
                "partner_id": row["partner_id"],
                "fields": json.loads(row["extracted"]),
                "attempts": [
                    dict(item)
                    for item in db.execute(
                        "SELECT * FROM invoice_exports WHERE document_id=? ORDER BY created DESC",
                        (row["id"],),
                    )
                ],
            }
            for row in db.execute("""
            SELECT id,partner_id,extracted FROM documents WHERE state='approved'
         AND COALESCE(json_extract(validation,'$.profile'),'invoice')='invoice'
            ORDER BY updated DESC""")
        ],
    }


async def send(journal: Journal, identifier: str, body: Send, actor: str) -> dict[str, Any]:
    attempt = uuid.uuid4().hex
    with journal.transaction() as db:
        row = document(db, identifier)
        preview = erp.render(row, body)
        if not preview["destination"]["ready"]:
            raise ValueError("Configure the destination before sending")
        if preview["digest"] != body.digest:
            raise ConflictError("Payload or destination changed. Preview again.")
        now = time.time()
        try:
            db.execute(
                "INSERT INTO invoice_exports VALUES(?,?,?,?,'sending','',?,?,?)",
                (attempt, identifier, body.provider, body.digest, actor, now, now),
            )
        except sqlite3.IntegrityError as exc:
            raise ConflictError(
                "This invoice already has a pending or completed ERP posting"
            ) from exc
        timeline(
            db,
            row["case_id"],
            "invoice.export_started",
            {
                "document_id": identifier,
                "provider": body.provider,
                "attempt": attempt,
                "digest": body.digest,
            },
            actor,
        )
    state, detail = await erp.deliver(preview)
    with journal.transaction() as db:
        changed = db.execute(
            """UPDATE invoice_exports SET state=?,detail=?,updated=?
          WHERE id=? AND state='sending'""",
            (state, detail[:300], time.time(), attempt),
        ).rowcount
        if not changed:
            raise ConflictError("Attempt was resolved during delivery")
        timeline(
            db,
            row["case_id"],
            "invoice.export_" + state,
            {"document_id": identifier, "attempt": attempt, "detail": detail[:300]},
            actor,
        )
        return dict(db.execute("SELECT * FROM invoice_exports WHERE id=?", (attempt,)).fetchone())


def reconcile(db: sqlite3.Connection, attempt: str, body: Resolution, actor: str) -> dict[str, Any]:
    row = db.execute("SELECT * FROM invoice_exports WHERE id=?", (attempt,)).fetchone()
    if not row:
        raise KeyError("Posting attempt not found")
    if row["state"] != "uncertain" and not (
        row["state"] == "sending" and time.time() - row["created"] > 300
    ):
        raise ConflictError("Only uncertain or interrupted deliveries can be resolved")
    state = "sent" if body.posted else "rejected"
    db.execute(
        "UPDATE invoice_exports SET state=?,detail=?,updated=? WHERE id=?",
        (state, body.evidence, time.time(), attempt),
    )
    doc = document(db, row["document_id"])
    timeline(
        db,
        doc["case_id"],
        "invoice.export_reconciled",
        {"document_id": doc["id"], "attempt": attempt, "state": state, "evidence": body.evidence},
        actor,
    )
    return {"state": state}
