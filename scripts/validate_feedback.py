"""Integration journey using both sibling applications and an isolated engine."""

import asyncio
import json
import logging
import os
import secrets
import socket
import tempfile
import threading
import time
import uuid
from pathlib import Path

import durable_attachment
import httpx
import redis
import uvicorn
from aiohttp import FormData
from aiohttp.test_utils import TestClient, TestServer
from blockchain.state_tracker import PalletStateTracker
from dashboard.app import app as pallet_app
from events_store.api import build_app
from events_store.store import EventsStore
from intellifim_schemas.event import CanonicalEvent
from jose import jwt
from mas.agents.simple_agent import SimpleProductAgent
from werkzeug.serving import make_server

from durable_engine.dashboard.server import create_app
from durable_engine.durable.bridges import intellifim_event


async def exercise(client, project, data, report, partner="reviewers"):
    async def send(path, **kwargs):
        response = await client.post("/v1/business/" + path, **kwargs)
        assert response.status in (200, 201, 202), await response.text()
        return await response.json()

    async def get(path):
        response = await client.get("/v1/business/" + path)
        assert response.status == 200, await response.text()
        return await response.json()

    async def wait(state):
        async with asyncio.timeout(15):
            while True:
                runs = (await get("runs"))["runs"]
                if runs and runs[0]["workflow"] == project + "-review":
                    run = await get("runs/" + runs[0]["id"])
                    if run["state"] == state:
                        return run
                    if run["state"] == "attention":
                        raise AssertionError(run["steps"])
                await asyncio.sleep(0.08)

    await send("attachments/" + project, json={"partner_id": partner})
    if project == "intellifim":
        event = intellifim_event("events.normalized", data, validate_schema=True)
        response = await client.post(
            "/v1/pipelines/intellifim-review/events", json=event.model_dump(mode="json")
        )
        assert response.status in (200, 202), await response.text()
    else:
        agent = SimpleProductAgent.__new__(SimpleProductAgent)
        agent.logger = logging.getLogger("test")
        agent.state_tracker = PalletStateTracker()
        agent.redis_client = redis.Redis.from_url(os.environ["PALLET_STATE_REDIS_URL"])
        await asyncio.to_thread(agent.send_alert, "temperature", data)
    run = await wait("waiting_document")
    case = await get("cases/" + run["case_id"])
    form = FormData()
    for key, val in {
        "case_id": case["id"],
        "request_id": case["requests"][0]["id"],
        "partner_id": partner,
    }.items():
        form.add_field(key, val)
    form.add_field(
        "file", json.dumps(report).encode(), filename="report.json", content_type="application/json"
    )
    doc = await send("portal/upload", data=form)
    await send(
        "documents/" + doc["id"] + "/review",
        json={
            "version": doc["version"],
            "decision": "approve",
            "fields": report,
            "note": "checked",
        },
    )
    await wait("waiting_approval")
    approval = (await get("approvals"))["approvals"][0]
    await send(
        "approvals/" + approval["id"] + "/decide",
        json={
            "version": approval["version"],
            "decision": "approve",
            "changes": {},
            "note": "checked",
        },
    )
    done = await wait("completed")
    receipt = next(s["output"] for s in done["steps"] if s["id"] == "confirm")
    assert receipt["run_id"] == run["id"]
    url = os.environ[project.upper() + "_REVIEW_URL"] + (
        "/investigations/close" if project == "intellifim" else "/api/inspections"
    )
    async with httpx.AsyncClient() as http:
        headers = {"Idempotency-Key": receipt["delivery_id"]}
        body = {
            k: v for k, v in receipt.items() if k not in ("delivery_id", "status", "reviewed_at")
        }
        assert (await http.post(url, headers=headers, json=body)).status_code == 403
        headers["Authorization"] = "Bearer " + os.environ[project.upper() + "_REVIEW_TOKEN"]
        assert (await http.post(url, headers=headers, json=body)).json() == receipt
        assert (
            await http.post(url, headers=headers, json={**body, "reviewer": "other"})
        ).status_code == 409
    if project == "intellifim":
        assert (await get("applications/local-ticketing/records/tickets"))["records"][0]["data"][
            "status"
        ] == "closed"
    print(project, receipt["status"], "confirmed and replay-safe")


async def main():
    secret = secrets.token_hex(32)
    store = EventsStore(os.environ["REVIEW_TEST_DB"])
    await store.init_schema()
    app = build_app(store=store, jwt_secret=secret, cors_origins=[])
    sock = socket.socket()
    sock.bind(("127.0.0.1", 0))
    fim = uvicorn.Server(uvicorn.Config(app, log_level="warning"))
    fim_task = asyncio.create_task(fim.serve(sockets=[sock]))
    pg = make_server("127.0.0.1", 0, pallet_app)
    threading.Thread(target=pg.serve_forever, daemon=True).start()
    try:
        for project, port in [
            ("PROVENANCEGUARD", pg.server_port),
            ("INTELLIFIM", sock.getsockname()[1]),
        ]:
            os.environ[project + "_REVIEW_TOKEN"] = secrets.token_hex(32)
            os.environ[project + "_REVIEW_URL"] = f"http://127.0.0.1:{port}"
        with tempfile.TemporaryDirectory() as tmp:
            async with TestClient(TestServer(create_app(Path(tmp)))) as client:
                os.environ.update(
                    DURABLE_ENGINE_URL=str(client.make_url("/")),
                    DURABLE_ENGINE_PIPELINE="provenanceguard-review",
                    DURABLE_ENGINE_OUTBOX=tmp + "/outbox.db",
                )
                data = {
                    "event_id": str(uuid.uuid4()),
                    "timestamp": "2026-12-02T01:02:03Z",
                    "ingest_timestamp": "2026-12-02T01:02:04Z",
                    "source": "wazuh.fim",
                    "event_type": "file.modified",
                    "host_id": "test-host",
                    "file_path": "/tmp/integration.txt",
                    "raw": {},
                }
                await store.insert_event(CanonicalEvent.model_validate(data))
                await exercise(
                    client,
                    "intellifim",
                    data,
                    {
                        "host_id": "test-host",
                        "analyst": "analyst",
                        "verdict": "confirmed",
                        "findings": "Reviewed",
                    },
                )
                token = jwt.encode(
                    {
                        "sub": str(uuid.uuid4()),
                        "username": "review",
                        "role": "analyst",
                        "exp": int(time.time()) + 60,
                    },
                    secret,
                    algorithm="HS256",
                )
                async with httpx.AsyncClient() as http:
                    res = await http.get(
                        os.environ["INTELLIFIM_REVIEW_URL"] + "/investigations",
                        headers={"Authorization": "Bearer " + token},
                    )
                    assert res.json()["investigations"][0]["state"] == "closed", res.text
                await exercise(
                    client,
                    "provenanceguard",
                    {"pallet_id": "TEST", "temperature": 12},
                    {"pallet_id": "TEST", "decision": "hold", "inspector": "inspector"},
                )
                assert PalletStateTracker().get_pallet("TEST")["inspection_status"] == "held"
                async with httpx.AsyncClient() as http:
                    url = os.environ["PROVENANCEGUARD_REVIEW_URL"]
                    assert (await http.get(url + "/")).status_code == 200
                    status = (await http.get(url + "/api/status")).json()
                    assert status["pallets"][0]["inspection"] == "held", status
                durable_attachment._close()
    finally:
        fim.should_exit = True
        await fim_task
        pg.shutdown()
        await store.aclose()


if __name__ == "__main__":
    asyncio.run(main())
