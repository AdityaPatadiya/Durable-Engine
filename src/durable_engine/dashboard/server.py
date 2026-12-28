"""Serve the dashboard and isolated, file-based engine runs on one origin."""

from __future__ import annotations

import asyncio
import contextlib
import json
import sqlite3
import time
import uuid
from collections.abc import Awaitable, Callable
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, Literal, TypedDict

from aiohttp import web
from pydantic import BaseModel, Field, ValidationError

from durable_engine import __version__
from durable_engine.config.models import (
    FixedWidthConfig,
    IngestionConfig,
)
from durable_engine.durable import files
from durable_engine.durable.api import JOURNAL_KEY
from durable_engine.durable.models import Destination as Receiver
from durable_engine.durable.models import Pipeline, canonical
from durable_engine.durable.store import ConflictError, Journal
from durable_engine.ingestion.base import FileReader
from durable_engine.ingestion.reader_factory import ReaderFactory

PACKAGE_DIR = Path(__file__).parent
MAX_UPLOAD_BYTES = 2 * 1024 * 1024
SAMPLES = {"csv": "sample.csv", "jsonl": "sample.jsonl", "fixed_width": "sample.fixed_width.txt"}


class Destination(TypedDict):
    name: str
    type: str
    format: str
    rate: int


DESTINATIONS: dict[str, Destination] = {
    "rest_api": {"name": "REST API", "type": "rest", "format": "json", "rate": 50},
    "grpc": {"name": "gRPC service", "type": "grpc", "format": "protobuf", "rate": 200},
    "message_queue": {"name": "Message queue", "type": "mq", "format": "xml", "rate": 500},
    "wide_column_db": {
        "name": "Wide-column database",
        "type": "widecolumn",
        "format": "avro",
        "rate": 1000,
    },
}


def now() -> str:
    return datetime.now(UTC).isoformat()


SinkId = Literal["rest_api", "grpc", "message_queue", "wide_column_db"]
DEFAULT_SINKS: tuple[SinkId, ...] = ("rest_api", "grpc", "message_queue", "wide_column_db")


class RunRequest(BaseModel):
    name: str = Field(default="Sample fan-out", min_length=1, max_length=80)
    source: Literal["csv", "jsonl", "fixed_width", "upload"] = "csv"
    file_name: str = Field(default="upload.csv", max_length=120)
    file_format: Literal["csv", "jsonl"] = "csv"
    content: str = Field(default="", max_length=MAX_UPLOAD_BYTES)
    sinks: list[SinkId] = Field(
        default_factory=lambda: list(DEFAULT_SINKS), min_length=1, max_length=4
    )
    workers: int = Field(default=4, ge=1, le=16)
    batch_size: int = Field(default=25, ge=1, le=1000)
    error_rate: float = Field(default=0, ge=0, le=1)
    retries: int = Field(default=3, ge=0, le=5)


class Dashboard:
    """Read current and prior file runs from the journal, including subsequent replays."""

    def __init__(self, data_dir: Path):
        self.data_dir = data_dir.resolve()
        self.data_dir.mkdir(parents=True, exist_ok=True)
        self.journal: Journal
        self.legacy: list[dict[str, Any]] = []
        self.samples: dict[str, list[dict[str, Any]]] = {}
        for path in self.data_dir.glob("*/summary.json"):
            with contextlib.suppress(OSError, ValueError, KeyError, TypeError):
                item = json.loads(path.read_text())
                if (
                    not isinstance(item, dict)
                    or item.get("id") != path.parent.name
                    or item.get("durable")
                ):
                    continue
                if item.get("state") in {"running", "stopping"}:
                    item["state"] = "interrupted"
                self.legacy.append(item)

    def snapshot(self, row: sqlite3.Row) -> dict[str, Any]:
        meta = json.loads(row["metadata"])
        key = row["id"]
        totals = files.counts(self.journal.db, key)
        sinks = []
        for name in dict.fromkeys(meta["settings"]["sinks"]):
            counts = totals.get(name, {})
            sinks.append(
                {
                    "id": name,
                    **DESTINATIONS[name],
                    "mode": "mock",
                    "connected": row["finished"] is None,
                    "circuit": "closed",
                    "success": counts.get("succeeded", 0),
                    "failure": sum(counts.get(state, 0) for state in ("failed", "uncertain")),
                    "queue_size": sum(
                        counts.get(state, 0) for state in ("pending", "retry", "inflight")
                    ),
                }
            )
        elapsed = max(0.001, (row["finished"] or time.time()) - row["started"])
        success = sum(s["success"] for s in sinks)
        failure = sum(s["failure"] for s in sinks)
        processed = success + failure
        rate = round(processed / elapsed, 2)
        samples = self.samples.setdefault(key, [])
        if not samples or samples[-1]["processed"] != processed:
            samples.append(
                {
                    "time": round(elapsed, 3),
                    "processed": processed,
                    "success": success,
                    "failure": failure,
                }
            )
            del samples[:-180]
        state = "stopping" if row["state"] == "draining" else row["state"]
        finished = (
            datetime.fromtimestamp(row["finished"], UTC).isoformat() if row["finished"] else None
        )
        events = [
            {
                "time": meta["started_at"],
                "message": "File saved to delivery journal",
                "level": "info",
            },
            {
                "time": finished or now(),
                "level": "warning" if failure else "info",
                "message": f"{processed} deliveries processed · {failure} failed",
            },
        ]
        return {
            **meta,
            "sinks": sinks,
            "durable": True,
            "state": state,
            "finished_at": finished,
            "ingested": row["accepted"],
            "success": success,
            "failure": failure,
            "processed": processed,
            "expected_deliveries": meta["total_records"] * len(sinks),
            "elapsed": round(elapsed, 2),
            "throughput": rate,
            "success_rate": round(success * 100 / processed, 2) if processed else None,
            "samples": samples,
            "events": events,
            "error": row["error"],
        }

    def recent(self) -> tuple[dict[str, Any] | None, list[dict[str, Any]]]:
        with self.journal.lock:
            rows = self.journal.db.execute(
                "SELECT * FROM file_runs ORDER BY started DESC LIMIT 20"
            ).fetchall()
            snapshots = [self.snapshot(r) for r in rows]
            history = [item for item in snapshots if item["finished_at"]]
            for item in history:
                path = self.data_dir / item["id"] / "summary.json"
                if not path.exists() and path.parent.exists():
                    path.write_text(canonical(item))
            history.extend(self.legacy)
            history.sort(key=lambda r: r["started_at"], reverse=True)
            return snapshots[0] if snapshots else None, history[:20]

    @property
    def history(self) -> list[dict[str, Any]]:
        return self.recent()[1]

    def get_run(self, run_id: str) -> dict[str, Any]:
        with self.journal.lock:
            row = self.journal.db.execute(
                "SELECT * FROM file_runs WHERE id=?", (run_id,)
            ).fetchone()
            if row:
                return self.snapshot(row)
        for item in self.legacy:
            if item["id"] == run_id:
                return item
        raise web.HTTPNotFound(text="Run not found")

    def start(self, request: RunRequest) -> dict[str, Any]:
        run_id = uuid.uuid4().hex
        directory = self.data_dir / run_id
        directory.mkdir()
        file_format: str
        if request.source == "upload":
            if not request.content.strip():
                raise ValueError("Choose a non-empty CSV or JSONL file.")
            if len(request.content.encode("utf-8")) > MAX_UPLOAD_BYTES:
                raise ValueError("Files must be smaller than 2 MB.")
            file_path = directory / f"input.{request.file_format}"
            file_path.write_text(request.content, encoding="utf-8")
            file_format = request.file_format
            source_name = Path(request.file_name).name
        else:
            file_path = PACKAGE_DIR / "samples" / SAMPLES[request.source]
            file_format = request.source
            source_name = file_path.name
        ingestion = IngestionConfig(
            file_path=str(file_path),
            file_format=file_format,
            fixed_width=FixedWidthConfig(
                column_widths=[10, 20, 15, 30, 10],
                column_names=["id", "name", "age", "email", "status"],
            ),
        )
        reader = ReaderFactory.create(ingestion)
        assert isinstance(reader, FileReader)
        preview: list[dict[str, object]] = []
        rows: list[str] = []
        total = 0
        # Validate the entire bounded file before accepting a run.
        for record in reader.read_records():
            rows.append(canonical(record.data))
            total += 1
            if total > 25000:
                raise ValueError("A dashboard run supports up to 25,000 records.")
            if len(preview) < 5:
                preview.append(record.data)
        if not total:
            raise ValueError("The file contains no records.")
        meta = {
            "id": run_id,
            "name": request.name,
            "source": request.source,
            "source_name": source_name,
            "total_records": total,
            "preview": preview,
            "started_at": now(),
            "settings": request.model_dump(exclude={"content"}),
        }
        pipeline = Pipeline(
            id="file-fanout",
            name="File fan-out",
            description="Managed dashboard file runs",
            destinations=[
                Receiver.model_validate(
                    {
                        "name": key,
                        "kind": "mock",
                        "format": DESTINATIONS[key]["format"],
                        "mock_latency_ms": 40,
                        "mock_error_rate": request.error_rate,
                        "concurrency": request.workers,
                        "rate_per_second": DESTINATIONS[key]["rate"],
                        "max_attempts": request.retries + 1,
                        "retry_base_seconds": 0.05,
                    }
                )
                for key in dict.fromkeys(request.sinks)
            ],
        )
        files.stage(self.journal, meta, rows, pipeline)
        return self.get_run(run_id)


@web.middleware
async def api_errors(
    request: web.Request, handler: Callable[[web.Request], Awaitable[web.StreamResponse]]
) -> web.StreamResponse:
    # State-changing browser requests must come from this dashboard's origin.
    if request.method not in {"GET", "HEAD", "OPTIONS"}:
        origin = request.headers.get("Origin")
        if origin and origin != f"{request.scheme}://{request.host}":
            return web.json_response(
                {"error": "Cross-origin requests are not allowed."}, status=403
            )
        multipart_upload = request.path in {
            "/v1/business/documents/upload",
            "/v1/business/portal/upload",
            "/v1/business/audit",
        }
        email_upload = (
            request.path == "/v1/business/partner-services/import"
            and request.content_type == "message/rfc822"
        )
        if (
            not email_upload
            and request.content_type != "application/json"
            and not (multipart_upload and request.content_type == "multipart/form-data")
        ):
            return web.json_response({"error": "Use application/json."}, status=415)
    try:
        return await handler(request)
    except ConflictError:
        raise
    except ValidationError as error:
        if request.path.startswith("/v1/"):
            raise
        return web.json_response({"error": "; ".join(e["msg"] for e in error.errors())}, status=400)
    except (ValueError, UnicodeError) as error:
        if request.path.startswith("/v1/"):
            raise
        return web.json_response({"error": str(error)}, status=400)
    except web.HTTPException as error:
        if request.path.startswith("/api/"):
            return web.json_response({"error": error.text}, status=error.status)
        raise


def create_app(data_dir: Path | None = None, *, durable_worker: bool = True) -> web.Application:
    dashboard = Dashboard(data_dir or Path("output/dashboard"))
    app = web.Application(client_max_size=12 * 1024 * 1024, middlewares=[api_errors])
    app[DASHBOARD_KEY] = dashboard

    async def index(request: web.Request) -> web.FileResponse:
        return web.FileResponse(
            PACKAGE_DIR / "static" / "index.html", headers={"Cache-Control": "no-cache"}
        )

    async def partner_index(request: web.Request) -> web.FileResponse:
        return web.FileResponse(
            PACKAGE_DIR / "static" / "partner.html", headers={"Cache-Control": "no-cache"}
        )

    async def status(request: web.Request) -> web.Response:
        current, history = await asyncio.to_thread(dashboard.recent)
        return web.json_response(
            {
                "version": __version__,
                "time": now(),
                "mode": "mock",
                "current": current,
                "history": history,
                "destinations": [{"id": key, **value} for key, value in DESTINATIONS.items()],
            },
            headers={"Cache-Control": "no-store"},
        )

    async def start_run(request: web.Request) -> web.Response:
        run = await asyncio.to_thread(
            dashboard.start, RunRequest.model_validate(await request.json())
        )
        return web.json_response(run, status=201)

    async def stop_run(request: web.Request) -> web.Response:
        with dashboard.journal.transaction() as db:
            row = db.execute("SELECT id FROM file_runs WHERE state='running'").fetchone()
            if not row:
                raise web.HTTPConflict(text="There is no active run to stop.")
            db.execute("UPDATE file_runs SET state='stopping' WHERE id=?", (row["id"],))
        return web.json_response(dashboard.get_run(row["id"]))

    async def details(request: web.Request) -> web.Response:
        return web.json_response(dashboard.get_run(request.match_info["run_id"]))

    async def failures(request: web.Request) -> web.Response:
        run_id = request.match_info["run_id"]
        if dashboard.get_run(run_id).get("durable"):
            with dashboard.journal.lock:
                return web.json_response({"records": files.failures(dashboard.journal.db, run_id)})
        entries: list[dict[str, Any]] = []
        # Run IDs come only from known summaries, never from an arbitrary filesystem path.
        for path in sorted((dashboard.data_dir / run_id / "dlq").glob("*.jsonl")):
            with path.open(encoding="utf-8") as handle:
                for line in handle:
                    with contextlib.suppress(ValueError):
                        entries.append(json.loads(line))
                    if len(entries) >= 500:
                        break
            if len(entries) >= 500:
                break
        return web.json_response({"records": entries, "limit": 500})

    app.router.add_get("/", index)
    app.router.add_get("/partner", partner_index)
    app.router.add_get("/api/status", status)
    app.router.add_post("/api/runs", start_run)
    app.router.add_post("/api/stop", stop_run)
    app.router.add_get("/api/runs/{run_id:[a-f0-9]{32}}", details)
    app.router.add_get("/api/runs/{run_id:[a-f0-9]{32}}/failures", failures)
    app.router.add_static("/assets/", PACKAGE_DIR / "static", show_index=False)

    from durable_engine.durable.api import install

    install(app, dashboard.data_dir / "platform", run_worker=durable_worker)
    dashboard.journal = app[JOURNAL_KEY]
    return app


DASHBOARD_KEY = web.AppKey("dashboard", Dashboard)
