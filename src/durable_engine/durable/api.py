"""Versioned, attachable HTTP API mounted alongside the existing dashboard."""

from __future__ import annotations

import asyncio
import hashlib
import hmac
import os
import time
from collections.abc import Awaitable, Callable
from pathlib import Path
from typing import Any

from aiohttp import web
from pydantic import ValidationError

from durable_engine.durable.models import Destination, Event, Pipeline
from durable_engine.durable.store import CapacityError, ConflictError, Journal
from durable_engine.durable.worker import Worker

Handler = Callable[[web.Request], Awaitable[web.StreamResponse]]

JOURNAL_KEY = web.AppKey("journal", Journal)
WORKER_KEY = web.AppKey("delivery_worker", Worker)


@web.middleware
async def platform_errors(request: web.Request, handler: Handler) -> web.StreamResponse:
    try:
        return await handler(request)
    except CapacityError as exc:
        return web.json_response({"error": str(exc)}, status=503, headers={"Retry-After": "5"})
    except ConflictError as exc:
        return web.json_response({"error": str(exc)}, status=409)
    except PermissionError as exc:
        return web.json_response({"error": str(exc)}, status=403)
    except web.HTTPException as exc:
        if request.path.startswith("/v1/"):
            return web.json_response({"error": exc.text}, status=exc.status)
        raise
    except KeyError as exc:
        if request.path.startswith("/v1/"):
            return web.json_response({"error": str(exc.args[0])}, status=404)
        raise
    except (ValidationError, ValueError) as exc:
        if request.path.startswith("/v1/"):
            return web.json_response({"error": str(exc)}, status=400)
        raise


def install(app: web.Application, directory: Path, run_worker: bool = True) -> None:
    from durable_engine.business.security import ACTOR_KEY, Access

    token = os.environ.get("DURABLE_ENGINE_TOKEN", "")
    access = Access(token)
    ingress_secret = os.environ.get("DURABLE_ENGINE_INGRESS_SECRET", "")
    journal = Journal(directory)
    app[JOURNAL_KEY] = journal
    worker: Worker | None = None
    task: asyncio.Task[None] | None = None
    experiments: dict[str, Any] = {"running": False, "report": None}
    experiment_task: asyncio.Task[None] | None = None

    @web.middleware
    async def security(request: web.Request, handler: Handler) -> web.StreamResponse:
        if request.path.startswith(("/v1/", "/api/")):
            # Public readiness exposes no event contents; UI assets remain accessible.
            if request.path != "/v1/health":
                identity = access.authenticate(request.headers.get("Authorization", ""))
                if identity is None:
                    return web.json_response({"error": "A bearer token is required"}, status=401)
                request[ACTOR_KEY] = identity
                if not access.allowed(identity, request.path, request.method):
                    return web.json_response(
                        {"error": "This account cannot perform that operation"}, status=403
                    )
            if request.method not in {"GET", "HEAD", "OPTIONS"}:
                origin = request.headers.get("Origin")
                if origin and origin != f"{request.scheme}://{request.host}":
                    return web.json_response(
                        {"error": "Cross-origin mutations are not allowed"}, status=403
                    )
            if ingress_secret and request.method == "POST" and request.path.endswith("/events"):
                body = await request.read()
                timestamp = request.headers.get("X-Engine-Timestamp", "")
                try:
                    fresh = abs(time.time() - int(timestamp)) <= 300
                except ValueError:
                    fresh = False
                expected = hmac.new(
                    ingress_secret.encode(), timestamp.encode() + b"." + body, hashlib.sha256
                ).hexdigest()
                if not fresh or not hmac.compare_digest(
                    expected, request.headers.get("X-Engine-Signature", "")
                ):
                    return web.json_response(
                        {"error": "Invalid or expired ingress signature"}, status=401
                    )
        return await handler(request)

    # Outer middleware handles conflicts before the demo's generic ValueError handler.
    app.middlewares.insert(0, security)
    app.middlewares.insert(1, platform_errors)

    async def startup(application: web.Application) -> None:
        nonlocal worker, task
        if not journal.pipelines():
            journal.put_pipeline(
                Pipeline(
                    id="local-demo",
                    name="Local durable archive",
                    destinations=[
                        Destination(name="archive", kind="sqlite", rate_per_second=1000),
                        Destination(
                            name="retry-demo",
                            kind="mock",
                            fail_first=1,
                            retry_base_seconds=0.1,
                            rate_per_second=1000,
                        ),
                    ],
                )
            )
        if run_worker:
            worker = Worker(journal)
            application[WORKER_KEY] = worker
            task = asyncio.create_task(worker.run(), name="durable-delivery-worker")

    async def cleanup(application: web.Application) -> None:
        if experiment_task and not experiment_task.done():
            experiment_task.cancel()
            await asyncio.gather(experiment_task, return_exceptions=True)
        if worker:
            worker.stop()
        if task:
            try:
                await asyncio.wait_for(asyncio.shield(task), 10)
            except TimeoutError:
                task.cancel()
                await asyncio.gather(task, return_exceptions=True)
            except Exception:
                # Worker health already records the failure. Always release the journal.
                pass
        journal.close()

    async def status(request: web.Request) -> web.Response:
        summary = await asyncio.to_thread(journal.summary)
        summary.update(
            pipelines=await asyncio.to_thread(journal.pipelines),
            worker_error=worker.error if worker else None,
        )
        return web.json_response(summary, headers={"Cache-Control": "no-store"})

    async def health(request: web.Request) -> web.Response:
        try:
            summary = await asyncio.to_thread(journal.summary)
            healthy = bool(summary["workers"]) and not (worker and worker.error)
            from durable_engine.business.api import BUSINESS_RUNNER_KEY

            business_worker = app.get(BUSINESS_RUNNER_KEY)
            healthy = healthy and not (business_worker and business_worker.error)
            return web.json_response(
                {
                    "status": "ready" if healthy else "no_active_worker",
                    "acceptance": "available",
                    "worker_count": len(summary["workers"]),
                },
                status=200 if healthy else 503,
            )
        except Exception:
            return web.json_response({"status": "journal_unavailable"}, status=503)

    async def pipelines(request: web.Request) -> web.Response:
        if request.method == "GET":
            return web.json_response({"pipelines": await asyncio.to_thread(journal.pipelines)})
        pipeline = Pipeline.model_validate(await request.json())
        if pipeline.id != request.match_info["pipeline"]:
            raise ValueError("Pipeline ID must match the URL")
        return web.json_response(await asyncio.to_thread(journal.put_pipeline, pipeline))

    async def accept(request: web.Request) -> web.Response:
        event = Event.model_validate(await request.json())
        result = await asyncio.to_thread(journal.accept, request.match_info["pipeline"], event)
        return web.json_response(result, status=200 if result["duplicate"] else 202)

    async def deliveries(request: web.Request) -> web.Response:
        rows = await asyncio.to_thread(
            journal.deliveries,
            request.query.get("state", ""),
            int(request.query.get("limit", 100)),
            int(request.query.get("after", 0)),
        )
        return web.json_response(
            {"deliveries": rows, "next_cursor": rows[-1]["cursor"] if rows else None}
        )

    async def delivery(request: web.Request) -> web.Response:
        return web.json_response(
            await asyncio.to_thread(journal.delivery, request.match_info["delivery"])
        )

    async def replay(request: web.Request) -> web.Response:
        body = await request.json()
        if (
            not isinstance(body, dict)
            or not isinstance(body.get("reason"), str)
            or type(body.get("force", False)) is not bool
        ):
            raise ValueError("Replay requires reason (string) and optional force (boolean)")
        return web.json_response(
            await asyncio.to_thread(
                journal.replay,
                request.match_info["delivery"],
                body["reason"],
                body.get("force", False),
            )
        )

    async def verify(request: web.Request) -> web.Response:
        return web.json_response(await asyncio.to_thread(journal.verify))

    async def resolve(request: web.Request) -> web.Response:
        body = await request.json()
        if not isinstance(body, dict) or not all(
            isinstance(body.get(key), str) for key in ("decision", "reason", "evidence")
        ):
            raise ValueError("Resolution requires decision, reason and evidence strings")
        return web.json_response(
            await asyncio.to_thread(
                journal.resolve,
                request.match_info["delivery"],
                body["decision"],
                body["reason"],
                body["evidence"],
            )
        )

    async def lab(request: web.Request) -> web.Response:
        nonlocal experiment_task
        if request.method == "POST":
            if experiments["running"]:
                raise ConflictError("An experiment is already running")
            experiments.update(running=True, report=None)

            async def run_experiments() -> None:
                from durable_engine.durable.lab import run_lab

                try:
                    experiments["report"] = await run_lab(directory / "experiments")
                except Exception as exc:
                    experiments["report"] = {"ok": False, "error": type(exc).__name__}
                finally:
                    experiments["running"] = False

            experiment_task = asyncio.create_task(run_experiments())
        return web.json_response(experiments, status=202 if request.method == "POST" else 200)

    async def metrics(request: web.Request) -> web.Response:
        from prometheus_client import CollectorRegistry, Gauge, generate_latest

        registry = CollectorRegistry()
        summary = await asyncio.to_thread(journal.summary)
        gauge = Gauge(
            "durable_deliveries", "Persisted deliveries by state", ["state"], registry=registry
        )
        for state in ("pending", "retry", "inflight", "succeeded", "failed", "uncertain"):
            gauge.labels(state=state).set(summary["deliveries"].get(state, 0))
        Gauge("durable_workers", "Workers with a recent heartbeat", registry=registry).set(
            len(summary["workers"])
        )
        Gauge(
            "durable_oldest_pending_seconds",
            "Age of oldest ready or retrying delivery",
            registry=registry,
        ).set(summary["oldest_pending_seconds"])
        return web.Response(body=generate_latest(registry), content_type="text/plain")

    async def capabilities(request: web.Request) -> web.Response:
        return web.json_response(
            {
                "api_version": "v1",
                "event_standard": "CloudEvents 1.0 (JSON object data)",
                "connectors": ["http", "sqlite", "mock", "kafka", "grpc", "mq", "widecolumn"],
                "optional_dependencies": {
                    "kafka": "durable-engine[kafka]",
                    "mq": "durable-engine[rabbitmq]",
                    "widecolumn": "durable-engine[cassandra] or [dynamodb]",
                },
                "receipt_contract": {
                    "delivery_id": "X-Delivery-ID",
                    "payload_hash": "X-Payload-SHA256",
                    "status": "committed",
                },
                "limits": {"event_bytes": 1048576, "page_size": 500, "max_destinations": 16},
                "authentication": "bearer" if token else "local development (no token configured)",
                "ingress_signature_required": bool(ingress_secret),
            }
        )

    async def openapi(request: web.Request) -> web.Response:
        from durable_engine.durable.openapi import definition

        return web.json_response(definition(authenticated=bool(token)))

    app.router.add_get("/v1/status", status)
    app.router.add_get("/v1/health", health)
    app.router.add_get("/v1/pipelines", pipelines)
    app.router.add_put("/v1/pipelines/{pipeline}", pipelines)
    app.router.add_post("/v1/pipelines/{pipeline}/events", accept)
    app.router.add_get("/v1/deliveries", deliveries)
    app.router.add_get("/v1/deliveries/{delivery}", delivery)
    app.router.add_post("/v1/deliveries/{delivery}/replay", replay)
    app.router.add_post("/v1/deliveries/{delivery}/resolve", resolve)
    app.router.add_get("/v1/verify", verify)
    app.router.add_get("/v1/lab", lab)
    app.router.add_post("/v1/lab", lab)
    app.router.add_get("/v1/metrics", metrics)
    app.router.add_get("/v1/capabilities", capabilities)
    app.router.add_get("/v1/openapi.json", openapi)
    from durable_engine.business.api import install as install_business

    install_business(app, journal, run_worker)
    app.on_startup.append(startup)
    app.on_cleanup.append(cleanup)
