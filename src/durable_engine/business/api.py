"""Business workspace and separately scoped partner portal HTTP endpoints."""

from __future__ import annotations

import asyncio
import json
import os
import sqlite3
import uuid
from pathlib import Path
from typing import Any, cast

from aiohttp import BodyPartReader, web
from aiohttp.helpers import content_disposition_header

from durable_engine.business import (
    attachments,
    audit,
    authenticity,
    documents,
    erp,
    events,
    exchange,
    execution,
    invoice_ai,
    mail,
    mail_worker,
    partner_services,
    payables,
    screening,
    sync,
    verification,
    versions,
    workspace,
)
from durable_engine.business.connectors import CATALOG, Actions, put_record, records
from durable_engine.business.runner import BusinessRunner
from durable_engine.business.security import ACTOR_KEY
from durable_engine.business.store import BusinessStore, timeline
from durable_engine.business.templates import catalog, examples, install_template, publish, seed
from durable_engine.business.tour import Tour
from durable_engine.durable.store import ConflictError, Journal

BUSINESS_KEY = web.AppKey("business_store", BusinessStore)
BUSINESS_RUNNER_KEY = web.AppKey("business_runner", BusinessRunner)
PREFIX = "/v1/business"


def install(app: web.Application, journal: Journal, run_worker: bool) -> None:
    store = BusinessStore(journal)
    tour = Tour()
    mailbox = mail_worker.MailWorker(store)
    app[BUSINESS_KEY] = store
    runner: BusinessRunner | None = None
    task: asyncio.Task[None] | None = None
    uploads = journal.directory / "documents"
    uploads.mkdir(exist_ok=True)

    async def startup(application: web.Application) -> None:
        nonlocal runner, task
        await asyncio.to_thread(seed, store)
        if run_worker:
            runner = BusinessRunner(store, mailbox)
            application[BUSINESS_RUNNER_KEY] = runner
            task = asyncio.create_task(runner.run(), name="business-workflows")

    async def cleanup(application: web.Application) -> None:
        if tour.task and not tour.task.done():
            tour.task.cancel()
            await asyncio.gather(tour.task, return_exceptions=True)
        if runner:
            runner.stop()
        if task:
            try:
                await asyncio.wait_for(asyncio.shield(task), 10)
            except TimeoutError:
                task.cancel()
                await asyncio.gather(task, return_exceptions=True)
            except Exception:
                pass

    def actor(request: web.Request) -> dict[str, Any]:
        return dict(
            request.get(ACTOR_KEY, {"id": "local-operator", "role": "admin", "partner_id": ""})
        )

    async def me(request: web.Request) -> web.Response:
        return web.json_response(
            {
                "identity": actor(request),
                "local_mode": not bool(os.environ.get("DURABLE_ENGINE_TOKEN")),
            }
        )

    async def status(request: web.Request) -> web.Response:
        def read() -> dict[str, Any]:
            with journal.lock:
                counts = {
                    name: journal.db.execute("SELECT COUNT(*) FROM " + table).fetchone()[0]
                    for name, table in [
                        ("cases", "cases"),
                        ("runs", "workflow_runs"),
                        ("documents", "documents"),
                    ]
                }
                counts["pending_approvals"] = journal.db.execute(
                    (
                        "SELECT COUNT(*) FROM approvals WHERE state='pending' AND (?='admin' "
                        "OR reviewer_role=?)"
                    ),
                    (actor(request)["role"], actor(request)["role"]),
                ).fetchone()[0]
                counts["documents_for_review"] = journal.db.execute(
                    "SELECT COUNT(*) FROM documents WHERE state='needs_review'"
                ).fetchone()[0]
                counts["sync_conflicts"] = journal.db.execute(
                    "SELECT COUNT(*) FROM sync_conflicts WHERE state='pending'"
                ).fetchone()[0]
                recent_sync = [
                    dict(row)
                    for row in journal.db.execute(
                        "SELECT id,config_id,state,created FROM sync_runs "
                        "ORDER BY created DESC LIMIT 30"
                    )
                ]
            return {
                **counts,
                "workflows": store.definitions("workflow"),
                "connections": store.definitions("connection"),
                "runs_recent": store.runs(20),
                "attachments": attachments.status(),
                "invoice_ai_ready": invoice_ai.ready(),
                "partner_services": {
                    "imap": mail_worker.ready("IMAP"),
                    "smtp": mail_worker.ready("SMTP"),
                    "gst": all(partner_services.credentials()),
                    "queued": journal.db.execute(
                        "SELECT COUNT(*) FROM decision_mail WHERE state='queued'"
                    ).fetchone()[0],
                },
                "worker_error": runner.error if runner else None,
                "sync_runs_recent": recent_sync,
            }

        return web.json_response(await asyncio.to_thread(read))

    async def definitions(request: web.Request) -> web.Response:
        kind = {"workflows": "workflow", "applications": "connection", "synchronizations": "sync"}[
            request.match_info["kind"]
        ]
        identifier = request.match_info.get("id")
        if request.method == "GET":
            if identifier:
                return web.json_response(await asyncio.to_thread(store.get, kind, identifier))
            return web.json_response({"items": await asyncio.to_thread(store.definitions, kind)})
        body = await request.json()
        if body.get("id") != identifier:
            raise ValueError("Definition ID must match its URL")
        return web.json_response(
            await asyncio.to_thread(store.put, kind, body, actor(request)["id"])
        )

    async def templates(request: web.Request) -> web.Response:
        if request.method == "GET":
            return web.json_response(
                {
                    "templates": await asyncio.to_thread(catalog, store),
                    "example": examples(store),
                    "connectors": CATALOG,
                }
            )
        body = await request.json()
        if "id" not in request.match_info:
            return web.json_response(
                await asyncio.to_thread(publish, store, body, actor(request)["id"]), status=201
            )
        return web.json_response(
            await asyncio.to_thread(
                install_template,
                store,
                request.match_info["id"],
                actor(request)["id"],
                body.get("connections", {}),
            )
        )

    async def runs(request: web.Request) -> web.Response:
        if request.method == "GET":
            return web.json_response({"runs": await asyncio.to_thread(store.runs)})
        body = await request.json()
        if not isinstance(body.get("input"), dict):
            raise ValueError("Workflow input must be an object")
        key = body.get("request_key") or uuid.uuid4().hex
        if not isinstance(key, str) or len(key) > 200:
            raise ValueError("Invalid workflow request key")
        result = await asyncio.to_thread(
            store.start,
            body["workflow_id"],
            body["input"],
            key,
            actor(request)["id"],
            body.get("case_id"),
        )
        return web.json_response(result, status=200 if result["duplicate"] else 202)

    async def run_detail(request: web.Request) -> web.Response:
        return web.json_response(await asyncio.to_thread(store.run, request.match_info["id"]))

    async def retry_step(request: web.Request) -> web.Response:
        body = await request.json()
        reason = body.get("reason", "")
        force = body.get("force", False)
        if not isinstance(reason, str) or not reason.strip() or type(force) is not bool:
            raise ValueError("A reason and boolean force flag are required")

        def apply() -> dict[str, Any]:
            with journal.transaction() as db:
                step = db.execute(
                    (
                        "SELECT s.*,r.case_id FROM workflow_steps s JOIN workflow_runs r ON r"
                        ".id=s.run_id WHERE s.run_id=? AND s.id=?"
                    ),
                    (request.match_info["id"], request.match_info["step"]),
                ).fetchone()
                if not step:
                    raise KeyError("Workflow step not found")
                if step["state"] not in {"failed", "uncertain"}:
                    raise ConflictError("Only failed/uncertain actions can be retried")
                if step["state"] == "uncertain" and not force:
                    raise ConflictError(
                        "Inspect the receiver before explicitly accepting duplicate risk"
                    )
                links = db.execute(
                    "SELECT d.id,d.state FROM deliveries d JOIN workflow_deliveries w ON "
                    "w.delivery_id=d.id WHERE w.run_id=? AND w.step=?",
                    (step["run_id"], step["id"]),
                ).fetchall()
                if db.execute(
                    "SELECT 1 FROM compensation_tasks WHERE run_id=? AND source_step=?",
                    (step["run_id"], step["id"]),
                ).fetchone():
                    raise ConflictError("Compensation already started. Create a new run.")
                if links:
                    for link in links:
                        if link["state"] in {"failed", "uncertain"}:
                            journal.replay_in(db, link["id"], reason, force)
                else:
                    db.execute(
                        "UPDATE workflow_steps SET "
                        "state='pending',cycle_attempts=0,available=0 WHERE run_id=? AND id=?",
                        (step["run_id"], step["id"]),
                    )
                timeline(
                    db,
                    step["case_id"],
                    "step.retry_authorized",
                    {"step": step["id"], "reason": reason[:2000], "force": force},
                    actor(request)["id"],
                )
                store.refresh(db, step["run_id"])
            return {"state": "pending"}

        return web.json_response(await asyncio.to_thread(apply))

    async def approvals(request: web.Request) -> web.Response:
        if request.method == "GET":
            return web.json_response(
                {
                    "approvals": await asyncio.to_thread(
                        store.approvals,
                        actor(request)["role"],
                        request.query.get("state", "pending"),
                    )
                }
            )
        body = await request.json()
        if not isinstance(body.get("changes", {}), dict) or type(body.get("version")) is not int:
            raise ValueError("Review version and editable changes are required")
        return web.json_response(
            await asyncio.to_thread(
                store.decide,
                request.match_info["id"],
                body["decision"],
                body.get("changes", {}),
                body.get("note", ""),
                actor(request),
                body["version"],
            )
        )

    async def cases(request: web.Request) -> web.Response:
        return web.json_response({"cases": await asyncio.to_thread(store.cases)})

    async def case(request: web.Request) -> web.Response:
        return web.json_response(await asyncio.to_thread(store.case, request.match_info["id"]))

    async def note(request: web.Request) -> web.Response:
        body = await request.json()
        text = body.get("text", "")
        if not isinstance(text, str) or not 1 <= len(text.strip()) <= 4000:
            raise ValueError("Case note must contain 1–4000 characters")

        def apply() -> None:
            with journal.transaction() as db:
                if not db.execute(
                    "SELECT id FROM cases WHERE id=?", (request.match_info["id"],)
                ).fetchone():
                    raise KeyError("Case not found")
                timeline(
                    db,
                    request.match_info["id"],
                    "case.note",
                    {"text": text.strip()},
                    actor(request)["id"],
                )

        await asyncio.to_thread(apply)
        return web.json_response({"saved": True})

    async def app_records(request: web.Request) -> web.Response:
        connection = await asyncio.to_thread(store.get, "connection", request.match_info["id"])
        if connection["kind"] != "local":
            raise ValueError("Use the external application API to edit its records")
        collection = request.match_info["collection"]

        def apply() -> dict[str, Any]:
            with journal.transaction() as db:
                if request.method == "GET":
                    return {"records": records(db, connection["id"], collection)}
                return put_record(
                    db,
                    connection["id"],
                    collection,
                    request.match_info["record"],
                    body["data"],
                    body["expected_version"],
                )

        body = await request.json() if request.method != "GET" else {}
        if body and (
            not isinstance(body.get("data"), dict) or type(body.get("expected_version")) is not int
        ):
            raise ValueError("Record data and expected_version are required")
        return web.json_response(await asyncio.to_thread(apply))

    async def orders(request: web.Request) -> web.Response:
        if request.method == "POST":
            return web.json_response(
                await asyncio.to_thread(
                    documents.save_po, store, await request.json(), actor(request)["id"]
                ),
                status=201,
            )
        with journal.lock:
            rows = journal.db.execute(
                "SELECT body FROM purchase_orders ORDER BY created DESC LIMIT 200"
            ).fetchall()
        return web.json_response({"purchase_orders": [json.loads(row[0]) for row in rows]})

    async def receipts(request: web.Request) -> web.Response:
        if request.method == "GET":
            with journal.lock:
                return web.json_response(
                    payables.get_receiving(journal.db, request.query.get("po_number", ""))
                )
        body = await request.json()
        if not isinstance(body, dict):
            raise ValueError("Expected a receipt or a correction reason")
        with journal.transaction() as db:
            if "id" in request.match_info:
                result = payables.void(
                    db, request.match_info["id"], body.get("reason", ""), actor(request)["id"]
                )
            else:
                result = payables.receive(db, body, actor(request)["id"])
        return web.json_response(result, status=201 if result.get("duplicate") is False else 200)

    async def history(request: web.Request) -> web.Response:
        with journal.lock:
            return web.json_response(
                versions.compare(
                    journal.db, request.match_info["id"], request.query.get("baseline", "")
                )
            )

    async def services(request: web.Request) -> web.Response:
        if request.method == "POST":
            body = await request.json()
            with journal.transaction() as db:
                result = partner_services.save(db, body, actor(request)["id"])
            return web.json_response(result)
        return web.json_response(mailbox.status())

    async def import_email(request: web.Request) -> web.Response:
        if request.content_type != "message/rfc822":
            raise ValueError("Upload an EML message")
        raw = bytearray()
        async for chunk in request.content.iter_chunked(65536):
            if len(raw) + len(chunk) > mail.MAX_MESSAGE:
                raise ValueError("Maximum message size is 15 MiB")
            raw.extend(chunk)
        result = await asyncio.to_thread(mail.ingest, store, bytes(raw))
        return web.json_response(result)

    async def check_mailbox(request: web.Request) -> web.Response:
        return web.json_response({"imported": await mailbox.fetch()})

    async def retry_delivery(request: web.Request) -> web.Response:
        body = await request.json()
        mail.retry(
            journal,
            request.match_info["id"],
            actor(request)["id"],
            body.get("accept_duplicate", False),
        )
        return web.json_response({"state": "queued"})

    async def gst_lookup(request: web.Request) -> web.Response:
        body = await request.json()
        partner = body.get("partner_id")
        if not isinstance(partner, str):
            raise ValueError("Partner ID required")
        await asyncio.to_thread(partner_services.refresh, journal, partner, force=True)
        with journal.lock:
            gstin = partner_services.settings(journal.db, partner).get("gstin")
            if not gstin:
                raise ValueError("Save a supplier GSTIN first")
            result = partner_services.registration(journal.db, gstin)
        return web.json_response(result)

    async def run_audit(request: web.Request) -> web.Response:
        """Audit a purchase register in memory. Nothing from the file is stored."""
        if request.content_type != "multipart/form-data":
            raise ValueError("Use a multipart upload")
        content = b""
        filename = ""
        fields: dict[str, str] = {}
        reader = await request.multipart()
        while part := await reader.next():
            if not isinstance(part, BodyPartReader):
                raise ValueError("Nested multipart uploads are not supported")
            if part.name == "file":
                if filename:
                    raise ValueError("Upload one file at a time")
                filename = (part.filename or "register.csv").replace("\\", "/").split("/")[-1]
                filename = "".join(c for c in filename if ord(c) >= 32)[:200]
                chunks = []
                size = 0
                while chunk := await part.read_chunk(64 * 1024):
                    size += len(chunk)
                    if size > audit.MAX_FILE:
                        raise ValueError("The register exceeds 10 MiB")
                    chunks.append(chunk)
                content = b"".join(chunks)
            elif part.name in {"company_gstin", "company_name", "mapping"}:
                value = await part.read(decode=False)
                if len(value) > 4000:
                    raise ValueError("Audit settings are too long")
                fields[part.name] = value.decode("utf-8")
            else:
                raise ValueError("Unknown multipart field")
        if not filename:
            raise ValueError("Choose a purchase register file")
        result = await asyncio.to_thread(
            audit.run,
            content,
            filename,
            company_gstin=fields.get("company_gstin", ""),
            company_name=fields.get("company_name", ""),
            mapping=audit.parse_mapping(fields.get("mapping", "")),
        )
        result["report_html"] = audit.report_html(result)
        result["findings_csv"] = audit.findings_csv(result)
        return web.json_response(result)

    async def audit_sample(request: web.Request) -> web.Response:
        return web.Response(
            body=audit.SAMPLE.read_bytes(),
            content_type="text/csv",
            headers={
                "Content-Disposition": content_disposition_header(
                    "attachment", filename="sample-purchase-register.csv"
                )
            },
        )

    async def exchange_overview(request: web.Request) -> web.Response:
        with journal.lock:
            result = exchange.overview(journal.db)
        return web.json_response(result)

    async def preview_export(request: web.Request) -> web.Response:
        mapping = erp.Export.model_validate(await request.json())
        with journal.lock:
            row = exchange.document(journal.db, request.match_info["id"])
        return web.json_response(erp.render(row, mapping))

    async def send_export(request: web.Request) -> web.Response:
        body = exchange.Send.model_validate(await request.json())
        result = await exchange.send(journal, request.match_info["id"], body, actor(request)["id"])
        return web.json_response(result)

    async def resolve_export(request: web.Request) -> web.Response:
        evidence = exchange.Resolution.model_validate(await request.json())
        with journal.transaction() as db:
            result = exchange.reconcile(
                db, request.match_info["id"], evidence, actor(request)["id"]
            )
        return web.json_response(result)

    async def issuers(request: web.Request) -> web.Response:
        if request.method == "POST":
            body = await request.json()
            with journal.transaction() as db:
                policy = authenticity.save(db, body, actor(request)["id"])
            return web.json_response(policy)
        with journal.lock:
            policies = [
                json.loads(r[0])
                for r in journal.db.execute(
                    "SELECT policy FROM document_issuers ORDER BY partner_id"
                )
            ]
        return web.json_response({"issuers": policies})

    def redact(report: dict[str, Any]) -> None:
        for key in ("duplicates", "three_way", "authenticity", "ai", "risk", "gst"):
            report.pop(key, None)

    def present(row: sqlite3.Row, *, partner: bool = False) -> dict[str, Any]:
        data = store.document_row(row)
        report = data["validation"]
        if partner:
            redact(report)
            return data
        if data["state"] == "needs_review":
            # Re-evaluate pending invoices when receipts arrive or earlier copies are rejected.
            profile, ref = verification.requested(journal.db, row["request_id"])
            live = verification.verify(
                journal.db,
                profile,
                data["extracted"],
                row["partner_id"],
                ref,
                identifier=row["id"],
                file_hash=row["sha256"],
            )
            if report.get("method") == "manual-review" and report.get("errors"):
                live["errors"].insert(0, report["errors"][0])
                live["valid"] = False
            live["method"] = report.get("method", "manual-review")
            screening.refresh(journal.db, row, live, data["extracted"])
            data["validation"] = live
        return data

    async def document_list(request: web.Request) -> web.Response:
        with journal.lock:
            rows = journal.db.execute(
                "SELECT * FROM documents ORDER BY created DESC LIMIT 200"
            ).fetchall()
            result = [present(row) for row in rows]
        return web.json_response({"documents": result})

    def check_document_access(identifier: str, identity: dict[str, Any]) -> sqlite3.Row:
        with journal.lock:
            row = journal.db.execute("SELECT * FROM documents WHERE id=?", (identifier,)).fetchone()
        if not row:
            raise KeyError("Document not found")
        if identity["role"] == "partner" and row["partner_id"] != identity["partner_id"]:
            raise KeyError("Document not found")
        return cast(sqlite3.Row, row)

    async def document_detail(request: web.Request) -> web.Response:
        row = check_document_access(request.match_info["id"], actor(request))
        with journal.lock:
            data = present(row, partner=actor(request)["role"] == "partner")
        if actor(request)["role"] != "partner":
            with journal.lock:
                profile, expected = verification.requested(journal.db, row["request_id"])
                data.update(profile=profile, expected=expected)
        return web.json_response(data)

    async def download(request: web.Request) -> web.FileResponse:
        row = check_document_access(request.match_info["id"], actor(request))
        path = uploads / row["storage_name"]
        return web.FileResponse(
            path,
            headers={
                "Content-Disposition": content_disposition_header(
                    "attachment", filename=row["filename"]
                ),
                "X-Content-Type-Options": "nosniff",
                "ETag": '"' + row["sha256"] + '"',
            },
        )

    async def upload(request: web.Request) -> web.Response:
        if request.content_type != "multipart/form-data":
            raise ValueError("Use a multipart upload")
        identity = actor(request)
        fields = {}
        path = None
        filename = ""
        media = "application/octet-stream"
        size = 0
        reader = await request.multipart()
        try:
            while part := await reader.next():
                if not isinstance(part, BodyPartReader):
                    raise ValueError("Nested multipart uploads are not supported")
                if part.name == "file":
                    if path is not None:
                        raise ValueError("Upload one file at a time")
                    filename = (part.filename or "").replace("\\", "/").split("/")[-1]
                    filename = "".join(c for c in filename if ord(c) >= 32)[:200]
                    extension = Path(filename).suffix.lower()
                    if extension not in mail.EXTENSIONS:
                        raise ValueError("Use EDI, PDF, text, JSON, CSV or image invoice")
                    path = uploads / (uuid.uuid4().hex + extension)
                    media = part.headers.get("Content-Type", media)
                    with path.open("xb") as handle:
                        while chunk := await part.read_chunk(64 * 1024):
                            size += len(chunk)
                            if size > mail.MAX_FILE:
                                raise ValueError("Document exceeds 10 MiB")
                            handle.write(chunk)
                        handle.flush()
                        os.fsync(handle.fileno())
                elif part.name in {"case_id", "partner_id", "request_id"}:
                    value = await part.read(decode=False)
                    if len(value) > 500:
                        raise ValueError("Upload metadata is too long")
                    fields[part.name] = value.decode("utf-8")
                else:
                    raise ValueError("Unknown multipart field")
            if not path or not size:
                raise ValueError("A nonempty document file is required")
            partner = (
                str(identity.get("partner_id", ""))
                if identity["role"] == "partner"
                else fields.get("partner_id", "")
            )
            case_id = fields.get("case_id", "")
            with journal.lock:
                case = journal.db.execute(
                    "SELECT partner_id FROM cases WHERE id=?", (case_id,)
                ).fetchone()
            if not case:
                raise KeyError("Case not found")
            if identity["role"] == "partner" and case["partner_id"] != partner:
                raise KeyError("Case not found")
            result = await asyncio.to_thread(
                documents.intake,
                store,
                path,
                filename,
                media,
                case_id,
                partner,
                fields.get("request_id", ""),
                identity["id"],
            )
            if identity["role"] == "partner":
                redact(result["validation"])
            return web.json_response(result, status=201)
        except BaseException:
            if path:
                path.unlink(missing_ok=True)
            raise

    async def review_document(request: web.Request) -> web.Response:
        body = await request.json()
        if not isinstance(body.get("fields"), dict) or type(body.get("version")) is not int:
            raise ValueError("Invoice fields and review version are required")
        return web.json_response(
            await asyncio.to_thread(
                documents.review,
                store,
                request.match_info["id"],
                body["fields"],
                body["decision"],
                body.get("note", ""),
                actor(request)["id"],
                body["version"],
                role=actor(request)["role"],
                risk_acknowledged=body.get("risk_acknowledged", False),
            )
        )

    async def validate_document(request: web.Request) -> web.Response:
        body = await request.json()
        if not isinstance(body.get("fields"), dict):
            raise ValueError("Document fields are required")
        row = check_document_access(request.match_info["id"], actor(request))
        signature = await asyncio.to_thread(documents.check_archive, store, row)
        if json.loads(row["validation"]).get("profile", "invoice") == "invoice":
            await asyncio.to_thread(partner_services.refresh, journal, row["partner_id"])
        with journal.lock:
            config, ref = verification.requested(journal.db, row["request_id"])
            result = verification.verify(
                journal.db,
                config,
                body["fields"],
                row["partner_id"],
                ref,
                identifier=row["id"],
                file_hash=row["sha256"],
            )
            screening.refresh(journal.db, row, result, body["fields"], signature)
        return web.json_response(result)

    async def sample(request: web.Request) -> web.Response:
        example = examples(store)
        identity = actor(request)
        if not example or (
            identity["role"] == "partner" and identity["partner_id"] != example["partner_id"]
        ):
            raise KeyError("No example invoice available")
        with journal.lock:
            po = documents.po_for(journal.db, example["po_number"])
        if not po:
            raise KeyError("Example purchase order not found")
        return web.Response(
            body=documents.sample_pdf(po, example),
            content_type="application/pdf",
            headers={"Content-Disposition": 'attachment; filename="sample-invoice.pdf"'},
        )

    async def portal(request: web.Request) -> web.Response:
        identity = actor(request)
        partner = identity.get("partner_id", "")
        example = examples(store)
        partners = []
        if identity["role"] == "admin":
            with journal.lock:
                partners = [
                    row[0]
                    for row in journal.db.execute(
                        "SELECT DISTINCT partner_id FROM document_requests ORDER BY partner_id"
                    )
                ]
            default = example.get("partner_id", "")
            if default and default not in partners:
                partners.append(default)
            partner = request.query.get("partner_id") or default or next(iter(partners), "")
        with journal.lock:
            requests = [
                {**dict(row), "profile": verification.requested(journal.db, row["id"])[0]["id"]}
                for row in journal.db.execute(
                    (
                        "SELECT r.*,c.title case_title FROM document_requests r JOIN cases c "
                        "ON c.id=r.case_id WHERE r.partner_id=? ORDER BY r.created DESC LIMIT"
                        " 200"
                    ),
                    (partner,),
                )
            ]
            docs = [
                present(row, partner=True)
                for row in journal.db.execute(
                    "SELECT * FROM documents WHERE partner_id=? ORDER BY created DESC LIMIT 200",
                    (partner,),
                )
            ]
        return web.json_response(
            {
                "partner_id": partner,
                "partners": partners,
                "example": example if example.get("partner_id") == partner else {},
                "requests": requests,
                "documents": docs,
                "cases": await asyncio.to_thread(store.cases, partner),
            }
        )

    async def sync_start(request: web.Request) -> web.Response:
        body = await request.json()
        if type(body.get("dry_run", True)) is not bool:
            raise ValueError("dry_run must be boolean")
        return web.json_response(
            await asyncio.to_thread(
                sync.begin,
                store,
                request.match_info["id"],
                body.get("dry_run", True),
                actor(request)["id"],
            ),
            status=202,
        )

    async def sync_get(request: web.Request) -> web.Response:
        return web.json_response(
            await asyncio.to_thread(sync.get_run, store, request.match_info["id"])
        )

    async def sync_apply(request: web.Request) -> web.Response:
        return web.json_response(
            await asyncio.to_thread(sync.apply_preview, store, request.match_info["id"])
        )

    async def sync_resolve(request: web.Request) -> web.Response:
        body = await request.json()
        actions = Actions(store)
        try:
            return web.json_response(
                await sync.SyncRunner(store, actions, asyncio.Event()).resolve(
                    request.match_info["id"],
                    body["side"],
                    body.get("note", ""),
                    actor(request)["id"],
                )
            )
        finally:
            await actions.close()

    async def routes(request: web.Request) -> web.Response:
        with journal.lock:
            db = journal.db
            data = {
                "subscriptions": [
                    json.loads(row[0]) for row in db.execute("SELECT body FROM event_subscriptions")
                ],
                "profiles": [
                    *verification.BUILTINS.values(),
                    *[
                        {**json.loads(row[0]), "custom": True}
                        for row in db.execute("SELECT body FROM verification_profiles")
                    ],
                ],
                "pipelines": [p["id"] for p in journal.pipelines()],
                "events": events.history(db) if request.query.get("history", "1") != "0" else [],
            }
        return web.json_response(data)

    async def configure(request: web.Request) -> web.Response:
        body = await request.json()
        if (
            not isinstance(body, dict)
            or body.get("id", request.match_info["id"]) != request.match_info["id"]
        ):
            raise ValueError("Expected a configuration matching the URL")
        body["id"] = request.match_info["id"]
        if request.path.startswith(PREFIX + "/subscriptions/"):
            result = events.save_subscription(store, body, actor(request)["id"])
        else:
            with journal.transaction() as db:
                result = verification.save(db, body, actor(request)["id"])
        return web.json_response(result)

    async def route_retry(request: web.Request) -> web.Response:
        identifier = request.match_info["id"]
        with journal.transaction() as db:
            if not db.execute(
                "UPDATE event_routes SET state='pending',available=0 WHERE id=? AND state='failed'",
                (identifier,),
            ).rowcount:
                raise ConflictError("Only failed routes can be retried")
            Journal.audit(db, "route.retry", identifier, {"actor": actor(request)["id"]})
        return web.json_response({"state": "pending"})

    async def callback(request: web.Request) -> web.Response:
        return web.json_response(
            execution.callback(
                store,
                request.match_info["id"],
                request.match_info["step"],
                await request.json(),
                actor(request),
            )
        )

    async def import_file(request: web.Request) -> web.Response:
        import tempfile

        from durable_engine.durable.bridges import ingest_file

        body = await request.json()
        if not isinstance(body, dict) or any(
            not isinstance(body.get(k, ""), str)
            for k in ("content", "format", "columns", "pipeline", "event_type")
        ):
            raise ValueError("Use text file content and string options")
        if not body.get("pipeline") or not body.get("format"):
            raise ValueError("Select a pipeline and file format")
        if not body.get("content") or len(body["content"].encode()) > 1024 * 1024:
            raise ValueError("Upload 1 byte to 1 MiB or use the streaming CLI")
        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder) / "input"
            path.write_text(body["content"], encoding="utf8")
            result = await asyncio.to_thread(
                ingest_file,
                journal,
                body["pipeline"],
                path,
                body["format"],
                columns=body.get("columns", ""),
                event_type=body.get("event_type", "file.record"),
                upload=True,
            )
        return web.json_response(result)

    async def demos(request: web.Request) -> web.Response:
        from durable_engine.business.examples import install as install_examples

        return web.json_response(
            await asyncio.to_thread(install_examples, store, actor(request)["id"])
        )

    async def overview(request: web.Request) -> web.Response:
        return web.json_response(await asyncio.to_thread(workspace.overview, journal))

    async def activity(request: web.Request) -> web.Response:
        return web.json_response(
            await asyncio.to_thread(
                workspace.activity,
                journal,
                request.query.get("kind", ""),
                max(0, min(2**63 - 1, int(request.query.get("offset", "0")))),
            )
        )

    async def explore(request: web.Request) -> web.Response:
        args = request.query
        return web.json_response(
            await asyncio.to_thread(
                workspace.explore,
                journal,
                args.get("q", "")[:200],
                args.get("source", ""),
                args.get("state", ""),
                max(0, min(2**63 - 1, int(args.get("before", "0")))),
            )
        )

    async def trace(request: web.Request) -> web.Response:
        return web.json_response(
            await asyncio.to_thread(workspace.trace, journal, request.match_info["id"])
        )

    async def demonstration(request: web.Request) -> web.Response:
        if request.method == "POST":
            body = await request.json()
            if not isinstance(body, dict):
                raise ValueError("Expected a demonstration configuration")
            tour.start(body.get("kind", "shipment"))
        return web.json_response(tour.view)

    app.router.add_get(PREFIX + "/activity", activity)
    app.router.add_get(PREFIX + "/workspace", overview)
    app.router.add_get(PREFIX + "/explorer", explore)
    app.router.add_get(PREFIX + "/explorer/{id}", trace)
    app.router.add_get(PREFIX + "/tour", demonstration)
    app.router.add_post(PREFIX + "/tour", demonstration)

    async def attach(request: web.Request) -> web.Response:
        body = await request.json()
        if not isinstance(body, dict):
            raise ValueError("Expected a reviewing partner")
        return web.json_response(
            await asyncio.to_thread(
                attachments.connect,
                store,
                request.match_info["id"],
                body.get("partner_id", ""),
                actor(request)["id"],
            )
        )

    app.router.add_post(PREFIX + "/attachments/{id}", attach)
    app.router.add_get(PREFIX + "/routing", routes)
    app.router.add_put(PREFIX + "/subscriptions/{id}", configure)
    app.router.add_put(PREFIX + "/verification-profiles/{id}", configure)
    app.router.add_post(PREFIX + "/routes/{id}/retry", route_retry)
    app.router.add_post(PREFIX + "/runs/{id}/steps/{step}/callback", callback)
    app.router.add_post(PREFIX + "/imports", import_file)
    app.router.add_post(PREFIX + "/examples/install", demos)
    app.router.add_get(PREFIX + "/me", me)
    app.router.add_get(PREFIX + "/status", status)
    app.router.add_get(PREFIX + "/templates", templates)
    app.router.add_post(PREFIX + "/templates", templates)
    app.router.add_post(PREFIX + "/templates/{id}/install", templates)
    app.router.add_get(PREFIX + "/{kind:workflows|applications|synchronizations}", definitions)
    app.router.add_get(PREFIX + "/{kind:workflows|applications|synchronizations}/{id}", definitions)
    app.router.add_put(PREFIX + "/{kind:workflows|applications|synchronizations}/{id}", definitions)
    app.router.add_get(PREFIX + "/runs", runs)
    app.router.add_post(PREFIX + "/runs", runs)
    app.router.add_get(PREFIX + "/runs/{id}", run_detail)
    app.router.add_post(PREFIX + "/runs/{id}/steps/{step}/retry", retry_step)
    app.router.add_get(PREFIX + "/approvals", approvals)
    app.router.add_post(PREFIX + "/approvals/{id}/decide", approvals)
    app.router.add_get(PREFIX + "/cases", cases)
    app.router.add_get(PREFIX + "/cases/{id}", case)
    app.router.add_post(PREFIX + "/cases/{id}/notes", note)
    app.router.add_get(PREFIX + "/applications/{id}/records/{collection}", app_records)
    app.router.add_put(PREFIX + "/applications/{id}/records/{collection}/{record}", app_records)
    app.router.add_get(PREFIX + "/goods-receipts", receipts)
    app.router.add_post(PREFIX + "/goods-receipts", receipts)
    app.router.add_post(PREFIX + "/goods-receipts/{id}/void", receipts)
    app.router.add_get(PREFIX + "/documents/{id}/versions", history)
    app.router.add_get(PREFIX + "/purchase-orders", orders)
    app.router.add_post(PREFIX + "/purchase-orders", orders)
    app.router.add_get(PREFIX + "/partner-services", services)
    app.router.add_post(PREFIX + "/partner-services", services)
    app.router.add_post(PREFIX + "/partner-services/import", import_email)
    app.router.add_post(PREFIX + "/partner-services/check", check_mailbox)
    app.router.add_post(PREFIX + "/partner-services/gst", gst_lookup)
    app.router.add_post(PREFIX + "/partner-services/mail/{id}/retry", retry_delivery)
    app.router.add_get(PREFIX + "/invoice-exchange", exchange_overview)
    app.router.add_post(PREFIX + "/invoice-exchange/{id}/preview", preview_export)
    app.router.add_post(PREFIX + "/invoice-exchange/{id}/send", send_export)
    app.router.add_post(PREFIX + "/invoice-exchange/{id}/reconcile", resolve_export)
    app.router.add_get(PREFIX + "/document-issuers", issuers)
    app.router.add_post(PREFIX + "/document-issuers", issuers)
    app.router.add_get(PREFIX + "/documents", document_list)
    app.router.add_post(PREFIX + "/documents/upload", upload)
    app.router.add_post(PREFIX + "/audit", run_audit)
    app.router.add_get(PREFIX + "/audit/sample", audit_sample)
    app.router.add_get(PREFIX + "/documents/{id}", document_detail)
    app.router.add_get(PREFIX + "/documents/{id}/download", download)
    app.router.add_post(PREFIX + "/documents/{id}/review", review_document)
    app.router.add_post(PREFIX + "/documents/{id}/validate", validate_document)
    app.router.add_get(PREFIX + "/samples/invoice.pdf", sample)
    app.router.add_get(PREFIX + "/portal/inbox", portal)
    app.router.add_post(PREFIX + "/portal/upload", upload)
    app.router.add_get(PREFIX + "/portal/documents/{id}", document_detail)
    app.router.add_get(PREFIX + "/portal/documents/{id}/download", download)
    app.router.add_get(PREFIX + "/portal/sample-invoice.pdf", sample)
    app.router.add_post(PREFIX + "/synchronizations/{id}/run", sync_start)
    app.router.add_get(PREFIX + "/sync-runs/{id}", sync_get)
    app.router.add_post(PREFIX + "/sync-runs/{id}/apply", sync_apply)
    app.router.add_post(PREFIX + "/sync-conflicts/{id}/resolve", sync_resolve)
    app.on_startup.append(startup)
    # Insert before the durable API closes its shared journal.
    app.on_cleanup.append(cleanup)
