"""Exercise dashboard HTTP requests against the actual fan-out engine."""

import asyncio
from collections.abc import AsyncIterator
from pathlib import Path

import pytest
import pytest_asyncio
from aiohttp.test_utils import TestClient, TestServer

from durable_engine.dashboard.server import DASHBOARD_KEY, create_app


@pytest_asyncio.fixture
async def dashboard_client(tmp_path: Path) -> AsyncIterator[TestClient]:
    async with TestClient(TestServer(create_app(tmp_path))) as client:
        yield client


async def finish(client: TestClient) -> dict:
    async with asyncio.timeout(8):
        while True:
            response = await client.get("/api/status")
            current = (await response.json())["current"]
            if current and current["state"] not in {"running", "stopping"}:
                return current
            await asyncio.sleep(0.05)


async def test_serves_dashboard_and_assets(dashboard_client: TestClient) -> None:
    for path in ["/", "/assets/styles.css", "/assets/app.js", "/assets/favicon.svg"]:
        response = await dashboard_client.get(path)
        assert response.status == 200
        assert await response.read()
    status = await (await dashboard_client.get("/api/status")).json()
    assert status["current"] is None
    assert status["history"] == []
    assert len(status["destinations"]) == 4


@pytest.mark.parametrize("source", ["csv", "jsonl", "fixed_width"])
async def test_samples_reach_all_destinations(dashboard_client: TestClient, source: str) -> None:
    response = await dashboard_client.post("/api/runs", json={"source": source})
    assert response.status == 201
    run = await finish(dashboard_client)
    assert run["state"] == "completed"
    assert run["ingested"] == 10
    assert run["success"] == 40
    assert run["failure"] == 0
    assert len(run["preview"]) == 5
    assert all(sink["success"] == 10 for sink in run["sinks"])
    detail = await dashboard_client.get(f"/api/runs/{run['id']}")
    assert (await detail.json())["id"] == run["id"]


async def test_uploaded_data_and_persisted_history(
    dashboard_client: TestClient, tmp_path: Path
) -> None:
    response = await dashboard_client.post(
        "/api/runs",
        json={
            "source": "upload",
            "file_format": "jsonl",
            "file_name": "../events.jsonl",
            "content": '{"order": 123}\n{"order": 456}\n',
            "sinks": ["rest_api"],
        },
    )
    assert response.status == 201
    run = await finish(dashboard_client)
    assert run["success"] == 2
    assert run["source_name"] == "events.jsonl"
    assert "content" not in run["settings"]
    assert (tmp_path / run["id"] / "summary.json").exists()
    restored = create_app(tmp_path)[DASHBOARD_KEY]
    assert restored.history[0]["id"] == run["id"]


async def test_failed_deliveries_are_inspectable(dashboard_client: TestClient) -> None:
    response = await dashboard_client.post(
        "/api/runs",
        json={
            "source": "upload",
            "file_format": "csv",
            "content": "id,name\n1,Alice\n",
            "sinks": ["rest_api"],
            "error_rate": 1,
            "retries": 0,
        },
    )
    assert response.status == 201
    run = await finish(dashboard_client)
    assert run["failure"] == 1
    response = await dashboard_client.get(f"/api/runs/{run['id']}/failures")
    failed = (await response.json())["records"]
    assert len(failed) == 1
    assert failed[0]["data"]["name"] == "Alice"
    assert failed[0]["error_metadata"]["sink"] == "rest_api"


async def test_rejects_overlapping_runs_and_drains_on_stop(dashboard_client: TestClient) -> None:
    request = {
        "source": "upload",
        "content": "id\n" + "\n".join(str(i) for i in range(150)),
        "sinks": ["rest_api"],
        "workers": 1,
        "batch_size": 1,
    }
    assert (await dashboard_client.post("/api/runs", json=request)).status == 201
    assert (await dashboard_client.post("/api/runs", json={})).status == 409
    assert (await dashboard_client.post("/api/stop", json={})).status == 200
    run = await finish(dashboard_client)
    assert run["state"] == "stopped"
    assert run["success"] == run["ingested"]
    assert (await dashboard_client.post("/api/stop", json={})).status == 409


@pytest.mark.parametrize(
    "payload",
    [
        {"sinks": []},
        {"workers": 0},
        {"batch_size": 0},
        {"error_rate": 2},
        {"source": "upload", "content": "not JSON", "file_format": "jsonl"},
        {"source": "upload", "content": ""},
        {"source": "../../config"},
        {"sinks": ["unknown"]},
    ],
)
async def test_rejects_invalid_runs(dashboard_client: TestClient, payload: dict) -> None:
    response = await dashboard_client.post("/api/runs", json=payload)
    assert response.status == 400
    assert (await response.json())["error"]


async def test_rejects_cross_origin_mutations(dashboard_client: TestClient) -> None:
    response = await dashboard_client.post(
        "/api/runs", json={}, headers={"Origin": "https://example.com"}
    )
    assert response.status == 403
    response = await dashboard_client.post("/api/runs", data="{}")
    assert response.status == 415
    response = await dashboard_client.get("/api/runs/" + "a" * 32 + "/failures")
    assert response.status == 404


async def test_repeated_runs_do_not_skip_checkpointed_records(
    dashboard_client: TestClient,
) -> None:
    for _ in range(2):
        assert (await dashboard_client.post("/api/runs", json={})).status == 201
        assert (await finish(dashboard_client))["success"] == 40
