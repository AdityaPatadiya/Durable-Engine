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

from durable_engine.business import documents, sync
from durable_engine.business.connectors import CATALOG, Actions, put_record, records
from durable_engine.business.runner import BusinessRunner
from durable_engine.business.security import ACTOR_KEY
from durable_engine.business.store import BusinessStore, timeline
from durable_engine.business.templates import catalog, examples, install_template, publish, seed
from durable_engine.durable.store import ConflictError, Journal

BUSINESS_KEY = web.AppKey("business_store", BusinessStore)
BUSINESS_RUNNER_KEY = web.AppKey("business_runner", BusinessRunner)
PREFIX = "/v1/business"


def install(app: web.Application, journal: Journal, run_worker: bool) -> None:
    store = BusinessStore(journal)
    app[BUSINESS_KEY] = store
    runner: BusinessRunner | None = None
    task: asyncio.Task[None] | None = None
    uploads = journal.directory / "documents"
    uploads.mkdir(exist_ok=True)

    async def startup(application: web.Application) -> None:
        nonlocal runner, task
        await asyncio.to_thread(seed, store)
        if run_worker:
            runner = BusinessRunner(store)
            application[BUSINESS_RUNNER_KEY] = runner
            task = asyncio.create_task(runner.run(), name="business-workflows")

    async def cleanup(application: web.Application) -> None:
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
                db.execute(
                    (
                        "UPDATE workflow_steps SET state='pending',cycle_attempts=0,available"
                        "=0 WHERE run_id=? AND id=?"
                    ),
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

    async def document_list(request: web.Request) -> web.Response:
        with journal.lock:
            rows = journal.db.execute(
                "SELECT * FROM documents ORDER BY created DESC LIMIT 200"
            ).fetchall()
            result = [store.document_row(row) for row in rows]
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
        return web.json_response(store.document_row(row))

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
                    if extension not in {".pdf", ".txt", ".json", ".csv", ".png", ".jpg", ".jpeg"}:
                        raise ValueError("Use a PDF, text, JSON, CSV or image invoice")
                    path = uploads / (uuid.uuid4().hex + extension)
                    media = part.headers.get("Content-Type", media)
                    with path.open("xb") as handle:
                        while chunk := await part.read_chunk(64 * 1024):
                            size += len(chunk)
                            if size > 10 * 1024 * 1024:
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
                raise ValueError("A nonempty invoice file is required")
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
            )
        )

    async def validate_document(request: web.Request) -> web.Response:
        body = await request.json()
        if not isinstance(body.get("fields"), dict):
            raise ValueError("Invoice fields are required")
        row = check_document_access(request.match_info["id"], actor(request))
        with journal.lock:
            result = documents.match_invoice(
                body["fields"],
                documents.po_for(journal.db, str(body["fields"].get("po_number", ""))),
                row["partner_id"],
            )
            if row["request_id"]:
                expected = journal.db.execute(
                    "SELECT po_number FROM document_requests WHERE id=?", (row["request_id"],)
                ).fetchone()
                if expected and body["fields"].get("po_number") != expected[0]:
                    result["valid"] = False
                    result["errors"].append("Invoice does not match the requested purchase order")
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
                dict(row)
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
                store.document_row(row)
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
    app.router.add_get(PREFIX + "/purchase-orders", orders)
    app.router.add_post(PREFIX + "/purchase-orders", orders)
    app.router.add_get(PREFIX + "/documents", document_list)
    app.router.add_post(PREFIX + "/documents/upload", upload)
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
