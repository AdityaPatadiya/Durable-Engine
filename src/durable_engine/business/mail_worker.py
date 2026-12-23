"""Read-only IMAP polling and SMTP delivery, isolated from workflow advancement."""

from __future__ import annotations

import asyncio
import contextlib
import hashlib
import imaplib
import os
import smtplib
import ssl
import time
from email.message import EmailMessage
from email.utils import formatdate
from typing import TYPE_CHECKING, Any

from durable_engine.business import mail, partner_services
from durable_engine.durable.store import Journal

if TYPE_CHECKING:
    from durable_engine.business.store import BusinessStore


def setting(name: str) -> str:
    return os.getenv("DURABLE_" + name, "")


def ready(protocol: str) -> bool:
    if not all(setting(protocol + "_" + key) for key in ("HOST", "USER", "PASSWORD")):
        return False
    if protocol == "SMTP":
        return bool(partner_services.EMAIL.fullmatch(setting("SMTP_FROM"))) and setting(
            "SMTP_SECURITY"
        ) in {"", "starttls", "tls"}
    return True


def poll(store: BusinessStore) -> int:
    """Keep the original message available. Only advance the cursor after durable handling."""
    host, user = setting("IMAP_HOST"), setting("IMAP_USER")
    folder = setting("IMAP_FOLDER") or "INBOX"
    if not valid_folder(folder):
        raise ValueError("Invalid folder")
    port = int(setting("IMAP_PORT") or 993)
    journal = store.journal
    with imaplib.IMAP4_SSL(
        host, port, ssl_context=ssl.create_default_context(), timeout=12
    ) as inbox:
        inbox.login(user, setting("IMAP_PASSWORD"))
        if inbox.select('"' + folder + '"', readonly=True)[0] != "OK":
            raise ValueError("Folder unavailable")
        validity = int(inbox.response("UIDVALIDITY")[1][0])
        key = hashlib.sha256(repr((host, port, user, folder, validity)).encode()).hexdigest()
        with journal.lock:
            row = journal.db.execute(
                "SELECT uid FROM mailbox_cursor WHERE mailbox=?", (key,)
            ).fetchone()
        last = row[0] if row else 0
        status, values = inbox.uid("SEARCH", "UID", f"{last + 1}:*")
        if status != "OK":
            raise ValueError("Search failed")
        uids = sorted(int(k) for k in values[0].split() if int(k) > last)[:10]
        count = 0
        for uid in uids:
            status, parts = inbox.uid("FETCH", str(uid), f"(BODY.PEEK[]<0.{mail.MAX_MESSAGE + 1}>)")
            if status != "OK":
                raise ValueError("Fetch failed")
            raw = next((p[1] for p in parts if isinstance(p, tuple)), None)
            if not isinstance(raw, bytes):
                raise ValueError("Attachment unavailable")
            result = mail.ingest(store, raw, "imap")
            if result["state"] == "imported":
                count += 1
            with journal.transaction() as db:
                db.execute(
                    """INSERT INTO mailbox_cursor VALUES(?,?,?) ON CONFLICT(mailbox)
                    DO UPDATE SET uid=MAX(uid,excluded.uid),updated=excluded.updated""",
                    (key, uid, time.time()),
                )
        return count


def valid_folder(folder: str) -> bool:
    return folder.isascii() and folder.isprintable() and not any(c in folder for c in ['"', "\\"])


def deliver(item: dict[str, Any]) -> tuple[str, str]:
    sending = False
    try:
        source = setting("SMTP_FROM")
        msg = EmailMessage()
        msg["From"] = source
        msg["To"] = item["recipient"]
        msg["Date"] = formatdate(localtime=False)
        msg["Message-ID"] = f"<{item['id']}@{source.split('@')[-1]}>"
        msg["Subject"] = f"Document {item['decision']} · {item['reference'] or item['document_id']}"
        action = (
            "Please submit a corrected document through the original request."
            if item["decision"] == "rejected"
            else "The document has been released to the next workflow step."
        )
        msg.set_content(
            f"Your document was {item['decision']}.\nReference: {item['reference']}\n"
            f"Document ID: {item['document_id']}\n\n{action}\n"
        )
        context = ssl.create_default_context()
        host = setting("SMTP_HOST")
        implicit = setting("SMTP_SECURITY") == "tls"
        port = int(setting("SMTP_PORT") or (465 if implicit else 587))
        smtp = (
            smtplib.SMTP_SSL(host, port, timeout=12, context=context)
            if implicit
            else smtplib.SMTP(host, port, timeout=12)
        )
        try:
            if not implicit:
                smtp.starttls(context=context)
            smtp.login(setting("SMTP_USER"), setting("SMTP_PASSWORD"))
            sending = True
            smtp.send_message(msg)
            return "sent", ""
        finally:
            smtp.close()
    except smtplib.SMTPResponseException as exc:
        return ("queued" if 400 <= exc.smtp_code < 500 else "failed"), f"SMTP {exc.smtp_code}"
    except smtplib.SMTPRecipientsRefused:
        return "failed", "Recipient refused"
    except Exception as exc:
        return ("uncertain" if sending else "queued"), type(exc).__name__


def send_one(journal: Journal) -> bool:
    now = time.time()
    with journal.lock:
        if not journal.db.execute(
            """SELECT 1 FROM decision_mail WHERE
          (state='queued' AND available<=?) OR (state='sending' AND updated<?) LIMIT 1""",
            (now, now - 300),
        ).fetchone():
            return False
    with journal.transaction() as db:
        db.execute(
            """UPDATE decision_mail SET state='uncertain',error='Interrupted during delivery'
            WHERE state='sending' AND updated<?""",
            (now - 300,),
        )
        row = db.execute(
            "SELECT * FROM decision_mail WHERE state='queued' AND available<=? "
            "ORDER BY available LIMIT 1",
            (now,),
        ).fetchone()
        if not row:
            return False
        route = partner_services.settings(db, row["partner_id"])
        if not route.get("send_decisions") or route["email"] != row["recipient"]:
            db.execute("UPDATE decision_mail SET state='cancelled' WHERE id=?", (row["id"],))
            return True
        db.execute(
            "UPDATE decision_mail SET state='sending',updated=?,attempts=attempts+1 WHERE id=?",
            (now, row["id"]),
        )
    state, error = deliver(dict(row))
    if state == "queued" and row["attempts"] >= 2:
        state = "failed"
    with journal.transaction() as db:
        db.execute(
            """UPDATE decision_mail SET state=?,error=?,available=?,updated=?
          WHERE id=? AND state='sending' AND attempts=?""",
            (
                state,
                error,
                time.time() + 30 * (row["attempts"] + 1),
                time.time(),
                row["id"],
                row["attempts"] + 1,
            ),
        )
        Journal.audit(
            db, "mail." + state, row["id"], {"document_id": row["document_id"], "error": error}
        )
    return True


class MailWorker:
    def __init__(self, store: BusinessStore):
        self.store = store
        self.busy = asyncio.Lock()
        self.checked: float | None = None
        self.error = ""
        self.delivery_error = ""

    async def fetch(self) -> int:
        if not ready("IMAP"):
            raise ValueError("Configure IMAP before checking the mailbox")
        if self.busy.locked():
            raise ValueError("Mailbox check already running")
        async with self.busy:
            try:
                count = await asyncio.to_thread(poll, self.store)
                self.error = ""
                return count
            except Exception as exc:
                self.error = type(exc).__name__
                raise ValueError(
                    "Could not read mailbox. Check connection and folder settings."
                ) from exc
            finally:
                self.checked = time.time()

    async def run(self, stop: asyncio.Event) -> None:
        async with asyncio.TaskGroup() as tasks:
            tasks.create_task(self.inbound(stop))
            tasks.create_task(self.outbound(stop))

    async def inbound(self, stop: asyncio.Event) -> None:
        while not stop.is_set():
            if ready("IMAP") and time.time() - (self.checked or 0) >= 60:
                with contextlib.suppress(ValueError):
                    await self.fetch()
            with contextlib.suppress(TimeoutError):
                await asyncio.wait_for(stop.wait(), 1)

    async def outbound(self, stop: asyncio.Event) -> None:
        while not stop.is_set():
            if ready("SMTP"):
                try:
                    await asyncio.to_thread(send_one, self.store.journal)
                    self.delivery_error = ""
                except Exception as exc:
                    self.delivery_error = type(exc).__name__
            with contextlib.suppress(TimeoutError):
                await asyncio.wait_for(stop.wait(), 1)

    def status(self) -> dict[str, Any]:
        journal = self.store.journal
        with journal.lock:
            db = journal.db
            partners = [
                partner_services.settings(db, row[0])
                for row in db.execute("SELECT partner_id FROM partner_services ORDER BY partner_id")
            ]
            for partner in partners:
                if partner["gstin"]:
                    partner["registration"] = partner_services.registration(db, partner["gstin"])
            return {
                "imap": ready("IMAP"),
                "smtp": ready("SMTP"),
                "gst": all(partner_services.credentials()),
                "checked": self.checked,
                "error": self.error,
                "delivery_error": self.delivery_error,
                "partners": partners,
                "received": [
                    dict(row)
                    for row in db.execute(
                        "SELECT * FROM received_mail ORDER BY created DESC LIMIT 50"
                    )
                ],
                "outgoing": [
                    dict(row)
                    for row in db.execute(
                        "SELECT * FROM decision_mail ORDER BY updated DESC LIMIT 50"
                    )
                ],
            }
