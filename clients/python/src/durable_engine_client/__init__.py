"""An attachable, dependency-free client. The outbox is a local acceptance boundary."""

from __future__ import annotations

import hashlib
import hmac
import json
import sqlite3
import threading
import time
import uuid
from pathlib import Path
from types import TracebackType
from typing import Any, cast
from urllib.error import HTTPError, URLError
from urllib.parse import quote, urlsplit
from urllib.request import HTTPRedirectHandler, ProxyHandler, Request, build_opener


def encode(value: Any) -> bytes:
    return json.dumps(
        value, sort_keys=True, separators=(",", ":"), ensure_ascii=False, allow_nan=False
    ).encode()


class DeliveryError(RuntimeError):
    def __init__(self, message: str, retryable: bool = True):
        super().__init__(message)
        self.retryable = retryable


class _NoRedirects(HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, hdrs, newurl):  # type: ignore[no-untyped-def]
        return None


class Client:
    def __init__(
        self,
        url: str = "http://127.0.0.1:8088",
        pipeline: str = "local-demo",
        token: str = "",
        signing_secret: str = "",
        timeout: float = 5,
    ):
        parsed = urlsplit(url)
        if (
            parsed.scheme not in {"http", "https"}
            or not parsed.hostname
            or parsed.username
            or parsed.query
            or parsed.fragment
        ):
            raise ValueError("Expected an HTTP(S) base URL without credentials, query or fragment")
        self.endpoint = url.rstrip("/") + "/v1/pipelines/" + quote(pipeline, safe="") + "/events"
        self.business_url = url.rstrip("/") + "/v1/business"
        self.token = token
        self.signing_secret = signing_secret
        if not 0 < timeout <= 120:
            raise ValueError("Client timeout must be between 0 and 120 seconds")
        self.timeout = timeout
        self.opener = build_opener(ProxyHandler({}), _NoRedirects())

    def _business(self, path: str, body: dict[str, Any] | bytes | None = None) -> dict[str, Any]:
        email = isinstance(body, bytes)
        headers = {"Content-Type": "message/rfc822" if email else "application/json"}
        if self.token:
            headers["Authorization"] = "Bearer " + self.token
        data = body if isinstance(body, bytes) else encode(body) if body is not None else None
        if email and data and len(data) > 15 * 1024 * 1024:
            raise DeliveryError("Email exceeds 15 MiB", retryable=False)
        if not email and data and len(data) > 1024 * 1024:
            raise DeliveryError("Workflow request exceeds 1 MiB", retryable=False)
        try:
            with self.opener.open(
                Request(
                    self.business_url + path,
                    data=data,
                    headers=headers,
                    method="POST" if body is not None else "GET",
                ),
                timeout=self.timeout,
            ) as response:
                raw = response.read(2 * 1024 * 1024 + 1)
                if len(raw) > 2 * 1024 * 1024:
                    raise DeliveryError("Business response exceeds 2 MiB", retryable=False)
                result = json.loads(raw)
                if not isinstance(result, dict):
                    raise DeliveryError("Expected a business API object response")
                return cast(dict[str, Any], result)
        except HTTPError as exc:
            raise DeliveryError(
                f"Business API returned HTTP {exc.code}", exc.code in {408, 429} or exc.code >= 500
            ) from exc
        except (URLError, TimeoutError, ConnectionError, ValueError) as exc:
            raise DeliveryError(f"Business response unavailable ({type(exc).__name__})") from exc

    def start_workflow(
        self,
        workflow_id: str,
        data: dict[str, Any],
        *,
        request_key: str,
        case_id: str | None = None,
    ) -> dict[str, Any]:
        """Start a saved workflow; reuse request_key when retrying the same input."""
        if not isinstance(data, dict) or not 1 <= len(request_key) <= 200:
            raise ValueError("Workflow input and a stable request key are required")
        body: dict[str, Any] = {
            "workflow_id": workflow_id,
            "input": data,
            "request_key": request_key,
        }
        if case_id:
            body["case_id"] = case_id
        return self._business("/runs", body)

    def record_goods_receipt(self, receipt: dict[str, Any]) -> dict[str, Any]:
        """Record accepted quantities. Retry with the same receipt ID and body."""
        return self._business("/goods-receipts", receipt)

    def goods_receipts(self, po_number: str) -> dict[str, Any]:
        return self._business("/goods-receipts?po_number=" + quote(po_number, safe=""))

    def invoice_exchange(self) -> dict[str, Any]:
        return self._business("/invoice-exchange")

    def preview_export(self, document_id: str, mapping: dict[str, Any]) -> dict[str, Any]:
        return self._business(
            "/invoice-exchange/" + quote(document_id, safe="") + "/preview", mapping
        )

    def send_export(
        self, document_id: str, mapping: dict[str, Any], *, digest: str
    ) -> dict[str, Any]:
        """Submit only the previously reviewed preview to the configured ERP."""
        return self._business(
            "/invoice-exchange/" + quote(document_id, safe="") + "/send",
            {**mapping, "digest": digest},
        )

    def reconcile_export(self, attempt_id: str, *, posted: bool, evidence: str) -> dict[str, Any]:
        return self._business(
            "/invoice-exchange/" + quote(attempt_id, safe="") + "/reconcile",
            {"posted": posted, "evidence": evidence},
        )

    def partner_services(self) -> dict[str, Any]:
        return self._business("/partner-services")

    def save_partner_services(self, settings: dict[str, Any]) -> dict[str, Any]:
        """Configure supplier routing and an optional GSTIN requirement as an administrator."""
        return self._business("/partner-services", settings)

    def import_email(self, raw: bytes) -> dict[str, Any]:
        """Submit a complete RFC 822 message to the same matcher used for IMAP."""
        return self._business("/partner-services/import", raw)

    def check_mailbox(self) -> dict[str, Any]:
        return self._business("/partner-services/check", {})

    def check_supplier_gst(self, partner_id: str) -> dict[str, Any]:
        return self._business("/partner-services/gst", {"partner_id": partner_id})

    def retry_decision_email(
        self, job_id: str, *, accept_duplicate: bool = False
    ) -> dict[str, Any]:
        return self._business(
            "/partner-services/mail/" + quote(job_id, safe="") + "/retry",
            {"accept_duplicate": accept_duplicate},
        )

    def document_issuers(self) -> dict[str, Any]:
        return self._business("/document-issuers")

    def save_document_issuer(self, policy: dict[str, Any]) -> dict[str, Any]:
        """Register a public certificate or update its policy as an administrator."""
        return self._business("/document-issuers", policy)

    def check_document(self, document_id: str, fields: dict[str, Any]) -> dict[str, Any]:
        return self._business(
            "/documents/" + quote(document_id, safe="") + "/validate", {"fields": fields}
        )

    def review_document(
        self,
        document_id: str,
        fields: dict[str, Any],
        *,
        version: int,
        decision: str,
        note: str,
        risk_acknowledged: bool = False,
    ) -> dict[str, Any]:
        return self._business(
            "/documents/" + quote(document_id, safe="") + "/review",
            {
                "fields": fields,
                "version": version,
                "decision": decision,
                "note": note,
                "risk_acknowledged": risk_acknowledged,
            },
        )

    def compare_documents(self, document_id: str, baseline: str = "") -> dict[str, Any]:
        return self._business(
            "/documents/"
            + quote(document_id, safe="")
            + "/versions?baseline="
            + quote(baseline, safe="")
        )

    def workflow_run(self, run_id: str) -> dict[str, Any]:
        return self._business("/runs/" + quote(run_id, safe=""))

    def submit_callback(self, run_id: str, step_id: str, data: dict[str, Any]) -> dict[str, Any]:
        """Resume a waiting step. Repeating the identical response is idempotent."""
        path = "/runs/" + quote(run_id, safe="") + "/steps/" + quote(step_id, safe="") + "/callback"
        return self._business(path, data)

    def business_case(self, case_id: str) -> dict[str, Any]:
        return self._business("/cases/" + quote(case_id, safe=""))

    def add_case_note(self, case_id: str, text: str) -> dict[str, Any]:
        return self._business("/cases/" + quote(case_id, safe="") + "/notes", {"text": text})

    def send_event(self, event: dict[str, Any]) -> dict[str, Any]:
        body = encode(event)
        if len(body) > 1024 * 1024:
            raise DeliveryError("Event exceeds 1 MiB", retryable=False)
        headers = {"Content-Type": "application/json"}
        if self.token:
            headers["Authorization"] = "Bearer " + self.token
        if self.signing_secret:
            timestamp = str(int(time.time()))
            headers["X-Engine-Timestamp"] = timestamp
            headers["X-Engine-Signature"] = hmac.new(
                self.signing_secret.encode(), timestamp.encode() + b"." + body, hashlib.sha256
            ).hexdigest()
        try:
            with self.opener.open(
                Request(self.endpoint, data=body, headers=headers, method="POST"),
                timeout=self.timeout,
            ) as response:
                result = json.loads(response.read(128 * 1024))
                if (
                    not isinstance(result, dict)
                    or result.get("durable") is not True
                    or "event_seq" not in result
                ):
                    raise DeliveryError("Server did not confirm durable acceptance")
                return cast(dict[str, Any], result)
        except HTTPError as exc:
            raise DeliveryError(
                f"Engine returned HTTP {exc.code}", exc.code in {408, 429} or exc.code >= 500
            ) from exc
        except (URLError, TimeoutError, ConnectionError, ValueError) as exc:
            raise DeliveryError(
                f"Engine acknowledgement unavailable ({type(exc).__name__})"
            ) from exc

    def publish(
        self,
        data: dict[str, Any],
        *,
        event_id: str | None = None,
        source: str = "urn:client",
        event_type: str = "data.changed",
        subject: str = "",
    ) -> dict[str, Any]:
        return self.send_event(
            make_event(
                data, event_id=event_id, source=source, event_type=event_type, subject=subject
            )
        )


def make_event(
    data: dict[str, Any],
    *,
    event_id: str | None = None,
    source: str = "urn:client",
    event_type: str = "data.changed",
    subject: str = "",
) -> dict[str, Any]:
    if not isinstance(data, dict):
        raise ValueError("Event data must be an object")
    return {
        "specversion": "1.0",
        "id": event_id or uuid.uuid4().hex,
        "source": source,
        "type": event_type,
        "subject": subject,
        "datacontenttype": "application/json",
        "data": data,
    }


class SpoolingClient:
    """Persist first, forward in the background, remove only after durable ACK.

    This does not share a transaction with a caller's business database. Use the
    caller's own transactional outbox when that atomic boundary is required.
    """

    def __init__(
        self,
        path: str | Path,
        client: Client | None = None,
        *,
        autostart: bool = True,
        max_pending: int = 100_000,
    ):
        self.client = client or Client()
        self.path = Path(path).resolve()
        self.path.parent.mkdir(parents=True, exist_ok=True)
        existed = self.path.exists()
        self.db = sqlite3.connect(self.path, check_same_thread=False, timeout=15)
        self.db.row_factory = sqlite3.Row
        # Same conservative WAL-reset guard as the independent engine package.
        version = sqlite3.sqlite_version_info
        patched = (
            version >= (3, 51, 3)
            or (version[:2] == (3, 44) and version >= (3, 44, 6))
            or (version[:2] == (3, 50) and version >= (3, 50, 7))
        )
        current_mode = self.db.execute("PRAGMA journal_mode").fetchone()[0].upper()
        if current_mode == "WAL" and not patched:
            self.db.close()
            raise RuntimeError("This WAL outbox requires a patched SQLite runtime")
        try:
            with self.db:
                self.db.execute("BEGIN IMMEDIATE")
                self.db.execute("CREATE TABLE IF NOT EXISTS storage_mode(mode TEXT PRIMARY KEY)")
                row = self.db.execute("SELECT mode FROM storage_mode").fetchone()
                mode = (
                    row[0]
                    if row
                    else (current_mode if existed else ("WAL" if patched else "DELETE"))
                )
                if mode not in {"WAL", "DELETE"} or (mode == "WAL" and not patched):
                    raise RuntimeError("This outbox requires a compatible SQLite runtime")
                self.db.execute("INSERT OR IGNORE INTO storage_mode VALUES(?)", (mode,))
        except BaseException:
            self.db.close()
            raise
        self.db.execute("PRAGMA journal_mode=" + mode)
        self.db.execute("PRAGMA synchronous=FULL")
        self.db.execute("CREATE TABLE IF NOT EXISTS target(endpoint TEXT PRIMARY KEY)")
        self.db.execute(
            "CREATE TABLE IF NOT EXISTS outbox(id TEXT PRIMARY KEY, body TEXT NOT NULL, "
            "state TEXT NOT NULL, attempts INTEGER NOT NULL DEFAULT 0, available REAL NOT NULL, "
            "lease TEXT, lease_until REAL, error TEXT)"
        )
        # A spool cannot silently be repointed to another engine or pipeline.
        self.db.execute("BEGIN IMMEDIATE")
        row = self.db.execute("SELECT endpoint FROM target").fetchone()
        if row and row[0] != self.client.endpoint:
            self.db.rollback()
            self.db.close()
            raise ValueError(
                "Outbox belongs to a different engine/pipeline; use a separate outbox file"
            )
        self.db.execute("INSERT OR IGNORE INTO target VALUES(?)", (self.client.endpoint,))
        self.db.commit()
        if max_pending < 1:
            self.db.close()
            raise ValueError("max_pending must be positive")
        self.max_pending = max_pending
        self.lock = threading.RLock()
        self.stop_event = threading.Event()
        self.wake = threading.Event()
        self.thread: threading.Thread | None = None
        self.error: str | None = None
        if autostart:
            self.thread = threading.Thread(target=self._run, daemon=True, name="durable-outbox")
            self.thread.start()

    def publish(
        self,
        data: dict[str, Any],
        *,
        event_id: str | None = None,
        source: str = "urn:client",
        event_type: str = "data.changed",
        subject: str = "",
    ) -> str:
        event = make_event(
            data, event_id=event_id, source=source, event_type=event_type, subject=subject
        )
        body = encode(event).decode()
        if len(body.encode()) > 1024 * 1024:
            raise ValueError("Event exceeds 1 MiB")
        key = hashlib.sha256(encode([event["source"], event["id"]])).hexdigest()
        with self.lock, self.db:
            self.db.execute("BEGIN IMMEDIATE")
            row = self.db.execute("SELECT body FROM outbox WHERE id=?", (key,)).fetchone()
            if row:
                if row[0] != body:
                    raise ValueError("Outbox event identity already exists with different content")
                return str(event["id"])
            count = self.db.execute("SELECT COUNT(*) FROM outbox WHERE state!='sent'").fetchone()[0]
            if count >= self.max_pending:
                raise DeliveryError("Local outbox capacity reached")
            self.db.execute(
                "INSERT INTO outbox(id,body,state,available) VALUES(?,?,'pending',?)",
                (key, body, time.time()),
            )
        self.wake.set()
        return str(event["id"])

    def pump_once(self) -> bool:
        now = time.time()
        lease = uuid.uuid4().hex
        with self.lock, self.db:
            self.db.execute("BEGIN IMMEDIATE")
            self.db.execute(
                "UPDATE outbox SET state='pending' WHERE state='sending' AND lease_until<?", (now,)
            )
            row = self.db.execute(
                "SELECT * FROM outbox WHERE state='pending' AND available<=? ORDER BY rowid "
                "LIMIT 1",
                (now,),
            ).fetchone()
            if not row:
                return False
            self.db.execute(
                "UPDATE outbox SET state='sending',lease=?,lease_until=?,attempts=attempts+1 "
                "WHERE id=?",
                (lease, now + max(30, self.client.timeout * 3), row["id"]),
            )
        state, error = "sent", ""
        try:
            self.client.send_event(json.loads(row["body"]))
        except DeliveryError as exc:
            state, error = ("pending" if exc.retryable else "failed"), str(exc)
        except Exception as exc:
            state, error = "pending", f"Unexpected client error: {type(exc).__name__}"
        with self.lock, self.db:
            self.db.execute(
                "UPDATE outbox SET state=?,error=?,available=?,lease=NULL,lease_until=NULL "
                "WHERE id=? AND lease=?",
                (
                    state,
                    error,
                    time.time() + min(60, 0.25 * 2 ** min(row["attempts"], 8)),
                    row["id"],
                    lease,
                ),
            )
            # Retain recent dedup identities, bound acknowledged payload retention.
            self.db.execute(
                "DELETE FROM outbox WHERE state='sent' AND rowid NOT IN "
                "(SELECT rowid FROM outbox WHERE state='sent' ORDER BY rowid DESC LIMIT 1000)"
            )
        return True

    def _run(self) -> None:
        try:
            while not self.stop_event.is_set():
                if not self.pump_once():
                    self.wake.wait(0.25)
                    self.wake.clear()
        except Exception as exc:
            self.error = f"Outbox worker stopped: {type(exc).__name__}"

    def status(self) -> dict[str, Any]:
        with self.lock:
            counts = dict(
                self.db.execute("SELECT state,COUNT(*) FROM outbox GROUP BY state").fetchall()
            )
        return {"counts": counts, "worker_error": self.error}

    def failed(self, limit: int = 100) -> list[dict[str, Any]]:
        with self.lock:
            return [
                dict(row)
                for row in self.db.execute(
                    "SELECT id,body,error,attempts FROM outbox WHERE state='failed' "
                    "ORDER BY rowid LIMIT ?",
                    (max(1, min(limit, 500)),),
                )
            ]

    def retry_failed(self, reason: str) -> int:
        """Operator retry after fixing a rejected pipeline, token or event contract."""
        if not reason.strip():
            raise ValueError("An operator reason is required")
        with self.lock, self.db:
            count = self.db.execute(
                "UPDATE outbox SET state='pending',available=?,error=? WHERE state='failed'",
                (time.time(), "Operator retry: " + reason[:1000]),
            ).rowcount
        self.wake.set()
        return count

    def flush(self, timeout: float = 5) -> bool:
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            counts = self.status()["counts"]
            if not sum(counts.get(s, 0) for s in ("pending", "sending", "failed")):
                return True
            if not self.thread:
                self.pump_once()
            self.wake.set()
            time.sleep(0.03)
        return False

    def close(self) -> None:
        self.stop_event.set()
        self.wake.set()
        if self.thread:
            self.thread.join(self.client.timeout + 2)
            if self.thread.is_alive():
                raise RuntimeError(
                    "Outbox thread is still finishing a request; close again after its timeout"
                )
        with self.lock:
            self.db.close()

    def __enter__(self) -> SpoolingClient:
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> None:
        self.close()


__all__ = ["Client", "DeliveryError", "SpoolingClient", "make_event"]
