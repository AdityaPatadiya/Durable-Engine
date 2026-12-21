"""Serve the dashboard and isolated, file-based engine runs on one origin."""

from __future__ import annotations

import asyncio
import contextlib
import json
import uuid
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, Literal, TypedDict

from aiohttp import web
from pydantic import BaseModel, Field, ValidationError

from durable_engine import __version__
from durable_engine.config.models import (
    CoreEngineConfig,
    DlqConfig,
    FixedWidthConfig,
    IngestionConfig,
    RateLimitConfig,
    RetryConfig,
    SimulationConfig,
    SinkConfig,
)
from durable_engine.ingestion.base import FileReader
from durable_engine.ingestion.reader_factory import ReaderFactory
from durable_engine.observability.metrics import MetricsCollector
from durable_engine.orchestrator.engine import FanOutEngine
from durable_engine.resilience.dlq import DeadLetterQueue
from durable_engine.sinks.sink_factory import SinkFactory
from durable_engine.transformation.transformer_registry import TransformerRegistry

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


@dataclass
class Run:
    id: str
    request: RunRequest
    directory: Path
    source_name: str
    total_records: int
    preview: list[dict[str, object]]
    metrics: MetricsCollector
    shutdown: asyncio.Event = field(default_factory=asyncio.Event)
    state: str = "running"
    started_at: str = field(default_factory=now)
    finished_at: str | None = None
    elapsed: float = 0
    error: str | None = None
    engine: FanOutEngine | None = None
    task: asyncio.Task[None] | None = None
    samples: list[dict[str, float | int]] = field(default_factory=list)
    events: list[dict[str, str]] = field(default_factory=list)
    last_processed: int = 0

    def event(self, message: str, level: str = "info") -> None:
        self.events.append({"time": now(), "message": message, "level": level})
        self.events = self.events[-80:]

    def snapshot(self) -> dict[str, Any]:
        elapsed = (
            self.metrics.elapsed_seconds if self.state in {"running", "stopping"} else self.elapsed
        )
        ingested = self.metrics.ingested_count
        if self.engine and self.engine._pipeline:
            ingested = self.engine._pipeline.records_ingested
        sinks = []
        for key in dict.fromkeys(self.request.sinks):
            m = self.metrics.get_sink_metrics(key)
            dispatcher = self.engine._dispatchers.get(key) if self.engine else None
            sinks.append(
                {
                    "id": key,
                    **DESTINATIONS[key],
                    "success": m.success if m else 0,
                    "failure": m.failure if m else 0,
                    "queue_size": dispatcher.queue.size if dispatcher else 0,
                    "circuit": dispatcher._circuit_breaker.state.value if dispatcher else "closed",
                    "connected": dispatcher._sink.is_connected if dispatcher else False,
                    "mode": "mock",
                }
            )
        success = self.metrics.get_total_success()
        failure = self.metrics.get_total_failure()
        return {
            "id": self.id,
            "name": self.request.name,
            "state": self.state,
            "started_at": self.started_at,
            "finished_at": self.finished_at,
            "source": self.request.source,
            "source_name": self.source_name,
            "total_records": self.total_records,
            "ingested": ingested,
            "success": success,
            "failure": failure,
            "processed": success + failure,
            "expected_deliveries": self.total_records * len(sinks),
            "throughput": round((success + failure) / elapsed, 2) if elapsed else 0,
            "success_rate": round(success * 100 / (success + failure), 2)
            if success + failure
            else None,
            "elapsed": round(elapsed, 2),
            "error": self.error,
            "sinks": sinks,
            "samples": self.samples,
            "events": self.events,
            "preview": self.preview,
            "settings": self.request.model_dump(exclude={"content"}),
        }


class Dashboard:
    """Own one active engine run and retain bounded, persisted run summaries."""

    def __init__(self, data_dir: Path) -> None:
        self.data_dir = data_dir.resolve()
        self.data_dir.mkdir(parents=True, exist_ok=True)
        self.current: Run | None = None
        self.history: list[dict[str, Any]] = []
        for path in self.data_dir.glob("*/summary.json"):
            with contextlib.suppress(OSError, ValueError, KeyError, TypeError):
                summary = json.loads(path.read_text())
                if not isinstance(summary, dict) or summary.get("id") != path.parent.name:
                    continue
                if summary.get("state") in {"running", "stopping"}:
                    summary["state"] = "interrupted"
                self.history.append(summary)
        self.history.sort(key=lambda item: item.get("started_at", ""), reverse=True)
        self.history = self.history[:20]

    async def start(self, request: RunRequest) -> Run:
        if self.current and self.current.state in {"running", "stopping"}:
            raise web.HTTPConflict(
                text="A pipeline is already running. Stop it before starting another."
            )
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
        total = 0
        # Validate the entire bounded file before accepting a run.
        for record in reader.read_records():
            total += 1
            if total > 25000:
                raise ValueError("A dashboard run supports up to 25,000 records.")
            if len(preview) < 5:
                preview.append(record.data)
        if not total:
            raise ValueError("The file contains no records.")
        metrics = MetricsCollector()
        sink_configs: dict[str, SinkConfig] = {
            key: SinkConfig(
                type=DESTINATIONS[key]["type"],
                transformer=DESTINATIONS[key]["format"],
                mode="mock",
                concurrency=request.workers,
                batch_size=1,
                topic="dashboard-records",
                partitions=1,
                rate_limit=RateLimitConfig(requests_per_second=DESTINATIONS[key]["rate"]),
                retry=RetryConfig(max_retries=request.retries, base_delay_ms=50, max_delay_ms=500),
                simulation=SimulationConfig(
                    latency_ms=40,
                    latency_jitter_ms=10,
                    error_rate=request.error_rate,
                    transient_error_rate=0.8,
                ),
            )
            for key in dict.fromkeys(request.sinks)
        }
        sinks = SinkFactory.create_all(sink_configs, metrics)
        run = Run(run_id, request, directory, source_name, total, preview, metrics)
        run.engine = FanOutEngine(
            config=CoreEngineConfig(
                name=request.name,
                worker_count=request.workers,
                batch_size=request.batch_size,
                max_queue_size=1000,
            ),
            reader=ReaderFactory.create(ingestion),
            transformer_registry=TransformerRegistry(),
            sinks=sinks,
            metrics=metrics,
            dlq=DeadLetterQueue(DlqConfig(output_dir=str(directory / "dlq"))),
            shutdown_event=run.shutdown,
        )
        run.event(f"Pipeline started · {total:,} source records · {len(sinks)} destinations")
        run.event(f"Reading {source_name}; destinations are in mock mode")
        self.current = run
        self._save(run)
        run.task = asyncio.create_task(self._execute(run))
        return run

    def _save(self, run: Run) -> None:
        path = run.directory / "summary.json"
        temporary = path.with_suffix(".tmp")
        temporary.write_text(json.dumps(run.snapshot(), default=str), encoding="utf-8")
        temporary.replace(path)

    async def _execute(self, run: Run) -> None:
        assert run.engine is not None
        engine_task = asyncio.create_task(run.engine.start())
        try:
            while not engine_task.done():
                done, _ = await asyncio.wait({engine_task}, timeout=0.4)
                processed = run.metrics.get_total_processed()
                run.samples.append(
                    {
                        "time": round(run.metrics.elapsed_seconds, 2),
                        "processed": processed,
                        "success": run.metrics.get_total_success(),
                        "failure": run.metrics.get_total_failure(),
                    }
                )
                run.samples = run.samples[-180:]
                if processed != run.last_processed:
                    run.event(
                        f"{processed:,} deliveries processed · "
                        f"{run.metrics.get_total_success():,} successful"
                    )
                    run.last_processed = processed
                if done:
                    break
            await engine_task
            run.state = "stopped" if run.shutdown.is_set() else "completed"
            if run.metrics.get_total_failure():
                run.event(
                    f"{run.metrics.get_total_failure():,} failed deliveries "
                    "saved to the dead-letter queue",
                    "warning",
                )
            run.event(
                "Pipeline stopped after draining queued records"
                if run.state == "stopped"
                else "Pipeline completed",
                "success",
            )
        except asyncio.CancelledError:
            run.shutdown.set()
            engine_task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await engine_task
            run.state = "interrupted"
            run.event("Run interrupted by dashboard shutdown", "warning")
        except Exception as error:
            run.state = "failed"
            run.error = str(error)
            run.event(f"Pipeline failed: {error}", "error")
        finally:
            # Cancel workers left behind by a failed/cancelled engine and close sinks.
            for dispatcher in run.engine._dispatchers.values():
                workers = dispatcher._workers
                for worker in workers:
                    if not worker.done():
                        worker.cancel()
                await asyncio.gather(*workers, return_exceptions=True)
                if dispatcher._sink.is_connected:
                    with contextlib.suppress(Exception):
                        await dispatcher._sink.close()
            run.elapsed = run.metrics.elapsed_seconds
            run.finished_at = now()
            self._save(run)
            self.history.insert(0, run.snapshot())
            self.history = self.history[:20]

    async def close(self) -> None:
        if self.current and self.current.task and not self.current.task.done():
            self.current.shutdown.set()
            try:
                await asyncio.wait_for(asyncio.shield(self.current.task), timeout=5)
            except TimeoutError:
                self.current.task.cancel()
                await self.current.task

    def get_run(self, run_id: str) -> dict[str, Any]:
        if self.current and self.current.id == run_id:
            return self.current.snapshot()
        for run in self.history:
            if run["id"] == run_id:
                return run
        raise web.HTTPNotFound(text="Run not found.")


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
        }
        if request.content_type != "application/json" and not (
            multipart_upload and request.content_type == "multipart/form-data"
        ):
            return web.json_response({"error": "Use application/json."}, status=415)
    try:
        return await handler(request)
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
        current = dashboard.current.snapshot() if dashboard.current else None
        return web.json_response(
            {
                "version": __version__,
                "time": now(),
                "mode": "mock",
                "current": current,
                "history": dashboard.history,
                "destinations": [{"id": key, **value} for key, value in DESTINATIONS.items()],
            },
            headers={"Cache-Control": "no-store"},
        )

    async def start_run(request: web.Request) -> web.Response:
        run = await dashboard.start(RunRequest.model_validate(await request.json()))
        return web.json_response(run.snapshot(), status=201)

    async def stop_run(request: web.Request) -> web.Response:
        run = dashboard.current
        if not run or run.state not in {"running", "stopping"}:
            raise web.HTTPConflict(text="There is no active run to stop.")
        run.state = "stopping"
        run.shutdown.set()
        run.event("Stop requested; draining queued records", "warning")
        return web.json_response(run.snapshot())

    async def details(request: web.Request) -> web.Response:
        return web.json_response(dashboard.get_run(request.match_info["run_id"]))

    async def failures(request: web.Request) -> web.Response:
        run_id = request.match_info["run_id"]
        dashboard.get_run(run_id)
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

    async def cleanup(application: web.Application) -> None:
        await dashboard.close()

    app.router.add_get("/", index)
    app.router.add_get("/partner", partner_index)
    app.router.add_get("/api/status", status)
    app.router.add_post("/api/runs", start_run)
    app.router.add_post("/api/stop", stop_run)
    app.router.add_get("/api/runs/{run_id:[a-f0-9]{32}}", details)
    app.router.add_get("/api/runs/{run_id:[a-f0-9]{32}}/failures", failures)
    app.router.add_static("/assets/", PACKAGE_DIR / "static", show_index=False)
    app.on_cleanup.append(cleanup)
    from durable_engine.durable.api import install

    install(app, dashboard.data_dir / "platform", run_worker=durable_worker)
    return app


DASHBOARD_KEY = web.AppKey("dashboard", Dashboard)
