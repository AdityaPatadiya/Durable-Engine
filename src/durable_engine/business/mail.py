"""Matched RFC 822 imports and transactional supplier decision notifications."""

from __future__ import annotations

import hashlib
import os
import re
import sqlite3
import time
import uuid
from email import policy
from email.parser import BytesParser
from pathlib import Path
from typing import TYPE_CHECKING, Any

from durable_engine.business import edi, partner_services
from durable_engine.durable.store import ConflictError, Journal

if TYPE_CHECKING:
    from durable_engine.business.store import BusinessStore

SCHEMA = """
CREATE TABLE IF NOT EXISTS received_mail(
 id TEXT PRIMARY KEY,channel TEXT NOT NULL,sender TEXT NOT NULL,
 document_id TEXT UNIQUE REFERENCES documents(id),reason TEXT NOT NULL,created REAL NOT NULL);
CREATE TABLE IF NOT EXISTS decision_mail(
 id TEXT PRIMARY KEY,document_id TEXT NOT NULL UNIQUE REFERENCES documents(id),
 partner_id TEXT NOT NULL,recipient TEXT NOT NULL,decision TEXT NOT NULL,
 reference TEXT NOT NULL,state TEXT NOT NULL,attempts INTEGER NOT NULL,
 available REAL NOT NULL,updated REAL NOT NULL,error TEXT NOT NULL);
CREATE INDEX IF NOT EXISTS mail_pending ON decision_mail(state,available);
CREATE TABLE IF NOT EXISTS mailbox_cursor(
 mailbox TEXT PRIMARY KEY,uid INTEGER NOT NULL,updated REAL NOT NULL);
"""
MAX_MESSAGE = 15 * 1024**2
MAX_FILE = 10 * 1024**2
EXTENSIONS = {".pdf", ".txt", ".json", ".csv", ".png", ".jpg", ".jpeg"} | edi.EXTENSIONS


class MailRejectedError(ValueError):
    """A safe reason for the administrator. Never include attachment contents."""


def parse(raw: bytes) -> tuple[str, str, str, str, bytes]:
    if not raw or len(raw) > MAX_MESSAGE:
        raise MailRejectedError("Empty message or message over 15 MiB")
    try:
        message = BytesParser(policy=policy.default).parsebytes(raw)
        headers = message.get_all("From", [])
        if len(headers) != 1 or headers[0].defects or len(headers[0].addresses) != 1:
            raise MailRejectedError("Expected one sender")
        sender = headers[0].addresses[0].addr_spec.lower()
        if not partner_services.EMAIL.fullmatch(sender) or len(sender) > 254:
            raise MailRejectedError("Invalid sender address")
        subjects = message.get_all("Subject", [])
        if len(subjects) != 1:
            raise MailRejectedError("Expected one subject")
        subject = str(subjects[0])
        parts = []
        for part in message.walk():
            if part.get_content_maintype() == "message":
                raise MailRejectedError("Forwarded message attachments are unsupported")
            if part.is_multipart():
                continue
            if part.get_content_disposition() == "attachment" or (
                part.get_filename() and part.get_content_disposition() != "inline"
            ):
                parts.append(part)
        if len(parts) != 1:
            raise MailRejectedError("Attach exactly one document per message")
        part = parts[0]
        filename = (part.get_filename() or "").replace("\\", "/").split("/")[-1]
        if (
            len(filename) > 200
            or not filename.isprintable()
            or Path(filename).suffix.lower() not in EXTENSIONS
        ):
            raise MailRejectedError("Use a named EDI, PDF, image, JSON, CSV or text attachment")
        content = part.get_payload(decode=True)
        if part.defects or not isinstance(content, bytes) or not 0 < len(content) <= MAX_FILE:
            raise MailRejectedError("Invalid attachment or attachment over 10 MiB")
        return sender, subject, filename, part.get_content_type(), content
    except MailRejectedError:
        raise
    except (ValueError, IndexError, UnicodeError, TypeError, AttributeError, RecursionError) as exc:
        raise MailRejectedError("Unreadable email message") from exc


def match(db: sqlite3.Connection, sender: str, subject: str) -> sqlite3.Row:
    owner = db.execute(
        "SELECT partner_id FROM partner_services WHERE email=? AND receive_email=1", (sender,)
    ).fetchone()
    if not owner:
        raise MailRejectedError("Sender has no enabled partner route")
    # Never guess the latest request. The supplier and exact reference must both match.
    tags = re.findall(r"\[(request|po|ref)\s*:\s*([^\]\r\n]{1,200})\]", subject, re.I)
    if len(tags) != 1:
        raise MailRejectedError(
            "Include exactly one [PO: reference] or [Request: ID] in the subject"
        )
    key, value = tags[0]
    field = "id" if key.lower() == "request" else "po_number"
    rows: list[sqlite3.Row] = db.execute(
        "SELECT * FROM document_requests WHERE partner_id=? "
        f"AND state='open' AND {field}=? LIMIT 2",
        (owner[0], value.strip()),
    ).fetchall()
    if len(rows) != 1:
        raise MailRejectedError("No unique open request for this partner and reference")
    return rows[0]


def record(
    db: sqlite3.Connection, key: str, channel: str, sender: str, document_id: str, partner: str
) -> None:
    route = partner_services.settings(db, partner)
    if not route.get("receive_email") or route["email"] != sender:
        raise MailRejectedError("Partner route changed during import")
    if db.execute(
        "SELECT 1 FROM received_mail WHERE id=? AND document_id IS NOT NULL", (key,)
    ).fetchone():
        raise ConflictError("Already imported")
    db.execute(
        "INSERT OR REPLACE INTO received_mail VALUES(?,?,?,?,?,?)",
        (key, channel, sender, document_id, "", time.time()),
    )


def refused(
    journal: Journal, key: str, channel: str, reason: str, sender: str = ""
) -> dict[str, Any]:
    with journal.transaction() as db:
        db.execute(
            """INSERT INTO received_mail VALUES(?,?,?,NULL,?,?)
          ON CONFLICT(id) DO UPDATE SET reason=excluded.reason,created=excluded.created
          WHERE document_id IS NULL""",
            (key, channel, sender, reason, time.time()),
        )
    return {"state": "held", "reason": reason}


def ingest(store: BusinessStore, raw: bytes, channel: str = "file") -> dict[str, Any]:
    from durable_engine.business import documents

    key = hashlib.sha256(raw).hexdigest()
    journal = store.journal
    sender = ""
    with journal.lock:
        old = journal.db.execute(
            "SELECT document_id FROM received_mail WHERE id=?", (key,)
        ).fetchone()
    if old and old[0]:
        return {"state": "duplicate", "document_id": old[0]}
    try:
        sender, subject, name, media, content = parse(raw)
        with journal.lock:
            request = match(journal.db, sender, subject)
        path = journal.directory / "documents" / (uuid.uuid4().hex + Path(name).suffix.lower())
        path.parent.mkdir(exist_ok=True)
        try:
            with path.open("xb") as handle:
                handle.write(content)
                handle.flush()
                os.fsync(handle.fileno())
            doc = documents.intake(
                store,
                path,
                name,
                media,
                request["case_id"],
                request["partner_id"],
                request["id"],
                "email:" + channel,
                mail_source=(key, channel, sender),
            )
        except Exception:
            path.unlink(missing_ok=True)
            raise
        return {"state": "imported", "document_id": doc["id"]}
    except MailRejectedError as exc:
        return refused(journal, key, channel, str(exc), sender)
    except (ConflictError, ValueError, KeyError):
        with journal.lock:
            old = journal.db.execute(
                "SELECT document_id FROM received_mail WHERE id=?", (key,)
            ).fetchone()
        if old and old[0]:
            return {"state": "duplicate", "document_id": old[0]}
        return refused(
            journal,
            key,
            channel,
            "Could not accept document. Check the request, file and quota",
            sender,
        )


def enqueue(db: sqlite3.Connection, row: sqlite3.Row, decision: str, reference: str) -> None:
    route = partner_services.settings(db, row["partner_id"])
    if not route.get("send_decisions"):
        return
    now = time.time()
    reference = " ".join(str(reference).split())[:150]
    db.execute(
        """INSERT INTO decision_mail VALUES(?,?,?,?,?,?,'queued',0,?,?,'')""",
        (
            uuid.uuid4().hex,
            row["id"],
            row["partner_id"],
            route["email"],
            decision,
            reference,
            now,
            now,
        ),
    )


def retry(journal: Journal, identifier: str, actor: str, accept_duplicate: bool) -> None:
    with journal.transaction() as db:
        row = db.execute("SELECT * FROM decision_mail WHERE id=?", (identifier,)).fetchone()
        if not row:
            raise KeyError("Email not found")
        if row["state"] == "uncertain" and accept_duplicate is not True:
            raise ConflictError("Check the mailbox first and confirm the risk of sending twice")
        if row["state"] not in {"failed", "uncertain"}:
            raise ConflictError("Email is not retryable")
        cfg = partner_services.settings(db, row["partner_id"])
        if not cfg.get("send_decisions") or cfg["email"] != row["recipient"]:
            raise ConflictError("The original partner route is no longer active")
        db.execute(
            "UPDATE decision_mail SET state='queued',available=?,updated=?,error='' WHERE id=?",
            (time.time(), time.time(), identifier),
        )
        Journal.audit(db, "mail.retry", identifier, {"actor": actor, "previous": row["state"]})
