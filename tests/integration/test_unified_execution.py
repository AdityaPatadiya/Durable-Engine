"""Public API journeys covering orchestration, event routes and the shared delivery ledger."""

import asyncio
import json

import pytest
import pytest_asyncio
from aiohttp import FormData
from aiohttp.test_utils import TestClient, TestServer

from durable_engine.dashboard.server import create_app
from durable_engine.durable.api import JOURNAL_KEY


@pytest_asyncio.fixture
async def client(tmp_path):
    async with TestClient(TestServer(create_app(tmp_path))) as value:
        yield value


async def request(client, path, body=None, method=None, status=None):
    response = await client.request(
        method or ("POST" if body is not None else "GET"),
        path if path.startswith("/v1/") else "/v1/business" + path,
        json=body,
    )
    assert response.status in ([status] if status else [200, 201, 202]), (
        path,
        await response.text(),
    )
    return await response.json()


async def until(client, path, check):
    async with asyncio.timeout(10):
        while True:
            value = await request(client, path)
            if check(value):
                return value
            await asyncio.sleep(0.05)


async def run_state(client, run, state):
    return await until(client, "/runs/" + run, lambda r: r["state"] == state)


async def workflow(client, name, steps, **kwargs):
    return await request(
        client,
        "/workflows/" + name,
        {"id": name, "name": name, "steps": [{"name": s["id"], **s} for s in steps], **kwargs},
        "PUT",
    )


async def start(client, name, **kwargs):
    return (
        await request(
            client,
            "/runs",
            {"workflow_id": name, "input": {"reference": "ref", **kwargs}, "request_key": "test"},
        )
    )["id"]


@pytest.mark.parametrize("shipment", [True, False])
async def test_alert_to_review_to_feedback(client, shipment):
    for _ in range(2):
        await request(client, "/examples/install", {})
    pipeline = "demo-sensors" if shipment else "demo-security"
    kind = "provenanceguard.alert.temperature" if shipment else "intellifim.events.normalized"
    field = "pallet_id" if shipment else "host_id"
    event = {
        "id": "one",
        "type": kind,
        "source": "urn:test",
        "data": {field: "ref", "partner_id": "demo-partner"},
    }
    for duplicate in [False, True]:
        result = await request(client, f"/v1/pipelines/{pipeline}/events", event)
        assert result["duplicate"] == duplicate
    runs = (await request(client, "/runs"))["runs"]
    assert len(runs) == 1
    run = runs[0]["id"]
    events = await request(client, "/explorer?source=" + pipeline)
    trace = await request(client, "/explorer/" + events["items"][0]["id"])
    assert trace["runs"][0]["id"] == run
    await run_state(client, run, "waiting_document")
    case = await request(client, "/cases/" + runs[0]["case_id"])
    portal = await request(client, "/portal/inbox?partner_id=demo-partner")
    assert portal["requests"][0]["id"] == case["requests"][0]["id"]
    form = FormData()
    for key, value in {
        "case_id": case["id"],
        "request_id": case["requests"][0]["id"],
        "partner_id": "demo-partner",
    }.items():
        form.add_field(key, value)
    fields = (
        {"pallet_id": "ref", "decision": "hold", "inspector": "K"}
        if shipment
        else {"host_id": "ref", "analyst": "K", "findings": "reviewed", "verdict": "confirmed"}
    )
    form.add_field(
        "file", json.dumps(fields).encode(), filename="report.json", content_type="application/json"
    )
    res = await client.post("/v1/business/portal/upload", data=form)
    assert res.status == 201, await res.text()
    doc = await res.json()
    assert doc["validation"]["valid"], doc
    url = "/documents/" + doc["id"] + "/review"
    body = {"decision": "approve", "note": "checked", "version": 1, "fields": fields}
    await request(client, url, {**body, "fields": {**fields, field: "wrong"}}, status=400)
    await request(client, url, body)
    await run_state(client, run, "waiting_approval")
    review = (await request(client, "/approvals"))["approvals"][0]
    await request(
        client,
        "/approvals/" + review["id"] + "/decide",
        {"decision": "approve", "version": review["version"], "changes": {}, "note": "agreed"},
    )
    done = await run_state(client, run, "completed")
    feedback = done["steps"][-1]
    assert len(feedback["deliveries"]) == (4 if shipment else 3)
    assert all(item["state"] == "succeeded" for item in feedback["deliveries"])
    case = await request(client, "/cases/" + case["id"])
    assert len(case["deliveries"]) == len(feedback["deliveries"]) + 2
    assert {
        "document.extracted",
        "document.verified",
        "document.approved",
        "workflow.completed",
        "delivery.succeeded",
    } <= {e["type"] for e in case["events"]}
    assert client.app[JOURNAL_KEY].verify()["ok"]


async def test_callback_transform_child_join_and_guarded_routes(client):
    await workflow(
        client, "child", [{"id": "copy", "kind": "set", "inputs": {"value": "{{input.value}}"}}]
    )
    await workflow(
        client,
        "flow",
        [
            {"id": "pause", "kind": "wait", "seconds": 0.05},
            {
                "id": "answer",
                "kind": "callback",
                "depends_on": ["pause"],
                "seconds": 30,
                "callback_schema": {"type": "object", "required": ["value"]},
            },
            {
                "id": "convert",
                "kind": "transform",
                "depends_on": ["answer"],
                "inputs": {"n": "{{steps.answer.value}}"},
                "transforms": {"n": "integer"},
            },
            {
                "id": "nested",
                "kind": "subworkflow",
                "workflow": "child",
                "depends_on": ["convert"],
                "inputs": {"value": "{{steps.convert.n}}"},
            },
            {"id": "join", "kind": "join", "depends_on": ["nested", "convert"]},
            {
                "id": "send",
                "kind": "publish",
                "depends_on": ["join"],
                "event_type": "order.ready",
                "inputs": {"amount": "{{steps.join.nested.steps.copy.value}}"},
            },
        ],
    )
    for target in ["flow", "child", "local-demo"]:
        await request(
            client,
            "/subscriptions/" + target,
            {
                "pattern": "order.*",
                "kind": "pipeline" if target == "local-demo" else "workflow",
                "target": target,
                "when": {"path": "data.amount", "op": "gt", "value": 10},
                "inputs": {"value": "{{data.amount}}"},
            },
            "PUT",
        )
    run = await start(client, "flow")
    await run_state(client, run, "waiting_callback")
    path = f"/runs/{run}/steps/answer/callback"
    await request(client, path, {}, status=400)
    for duplicate in [False, True]:
        assert (await request(client, path, {"value": "42"}))["duplicate"] == duplicate
    await request(client, path, {"value": "45"}, status=409)
    done = await run_state(client, run, "completed")
    await until(
        client,
        "/cases/" + done["case_id"],
        lambda c: len(c["runs"]) == 3 and len(c["deliveries"]) == 2,
    )
    events = (await request(client, "/routing"))["events"]
    published = next(e for e in events if e["type"] == "order.ready" and e["source"] == "internal")
    assert published["body"]["data"] == {"amount": 42}
    assert sorted(r["state"] for r in published["routes"]) == [
        "blocked",
        "dispatched",
        "dispatched",
    ]


async def test_replay_only_failed_destination(client, monkeypatch):
    from durable_engine.durable.connectors import MockConnector, Outcome

    async def recovering_receiver(self, delivery, config):
        if delivery["attempts"] == 1:
            return Outcome("failed", "Receiver offline")
        return Outcome("succeeded", receipt={"accepted": True})

    monkeypatch.setattr(MockConnector, "send", recovering_receiver)
    await request(
        client,
        "/v1/pipelines/subset",
        {
            "id": "subset",
            "name": "Subset",
            "destinations": [
                {"kind": "sqlite", "name": "ok"},
                {"kind": "mock", "name": "bad", "max_attempts": 1},
            ],
        },
        "PUT",
    )
    await workflow(
        client,
        "multiple",
        [{"id": "send", "kind": "fanout", "pipeline": "subset", "event_type": "example"}],
    )
    run = await start(client, "multiple")
    await run_state(client, run, "attention")
    await request(client, f"/runs/{run}/steps/send/retry", {"reason": "receiver ready"})
    step = (await run_state(client, run, "completed"))["steps"][0]
    assert {d["destination"]: d["attempts"] for d in step["deliveries"]} == {"ok": 1, "bad": 2}


async def test_compensation_releases_inventory_and_prevents_unsafe_retry(client):
    inventory = "/applications/local-warehouse/records/inventory"
    record = (await request(client, inventory))["records"][0]
    await workflow(
        client,
        "undo",
        [
            {
                "id": "reserve",
                "kind": "action",
                "connection": "local-warehouse",
                "operation": "stock.reserve",
                "inputs": {"sku": record["id"], "quantity": 1, "order_id": "o1"},
            },
            {"id": "expire", "kind": "callback", "depends_on": ["reserve"], "seconds": 0.05},
            {
                "id": "release",
                "kind": "compensation",
                "connection": "local-warehouse",
                "operation": "stock.release",
                "compensate": "reserve",
                "on_failure": "expire",
                "depends_on": ["expire"],
                "inputs": {"reservation_id": "{{steps.reserve.reservation_id}}"},
            },
        ],
    )
    run = await start(client, "undo")
    done = await until(client, "/runs/" + run, lambda r: r["steps"][-1]["state"] == "completed")
    assert done["steps"][-1]["output"]["status"] == "released"
    assert (await request(client, inventory))["records"][0]["data"] == record["data"]
    await request(client, f"/runs/{run}/steps/expire/retry", {"reason": "unsafe"}, status=409)


@pytest.mark.parametrize(
    ("kind", "content"),
    [
        ("csv", "sku,qty\nABC,02\n"),
        ("jsonl", '{"sku":"ABC","qty":"02"}\n'),
        ("fixed_width", "ABC02\n"),
    ],
)
async def test_import_and_profile_snapshot(client, kind, content):
    profile = {
        "name": "Positive quantity",
        "reference_field": "sku",
        "field_schema": {"type": "object"},
        "rules": [{"path": "fields.qty", "op": "gt", "value": 0}],
    }
    await request(client, "/verification-profiles/positive", profile, "PUT")
    await workflow(
        client,
        "incoming",
        [
            {
                "id": "check",
                "kind": "verification",
                "profile": "positive",
                "inputs": {"sku": "{{input.sku}}", "qty": "{{input.qty}}"},
            }
        ],
        case_key="{{input.sku}}",
        case_title="{{input.sku}}",
        trigger={"pipeline": "local-demo", "event_types": ["stock.import"]},
    )
    for count in [1, 0]:
        result = await request(
            client,
            "/imports",
            {
                "format": kind,
                "content": content,
                "columns": "sku:3,qty:2",
                "event_type": "stock.import",
                "pipeline": "local-demo",
            },
        )
        assert result["accepted"] == count
    runs = (await request(client, "/runs"))["runs"]
    assert len(runs) == 1
    assert (await run_state(client, runs[0]["id"], "completed"))["steps"][0]["output"][
        "validation"
    ]["valid"]


async def test_scoped_callback_and_frozen_profile_survive_restart(tmp_path, monkeypatch):
    monkeypatch.setenv("DURABLE_ENGINE_TOKEN", "admin-token")
    monkeypatch.setenv("CARRIER_TOKEN", "carrier-token")
    monkeypatch.setenv("OTHER_TOKEN", "other-token")
    monkeypatch.setenv(
        "DURABLE_ENGINE_ACCOUNTS",
        json.dumps(
            [
                {"role": "callback", "id": "carrier", "token_env": "CARRIER_TOKEN"},
                {"role": "callback", "id": "other", "token_env": "OTHER_TOKEN"},
            ]
        ),
    )
    admin = {"Authorization": "Bearer admin-token"}
    profile = {"name": "Dispatch", "reference_field": "id", "field_schema": {"type": "object"}}
    async with TestClient(TestServer(create_app(tmp_path)), headers=admin) as client:
        await request(client, "/verification-profiles/check", profile, "PUT")
        await workflow(
            client,
            "dispatch",
            [
                {"id": "ack", "kind": "callback", "callback_actor": "carrier", "seconds": 60},
                {
                    "id": "verify",
                    "kind": "verification",
                    "depends_on": ["ack"],
                    "profile": "check",
                    "reference": "{{input.reference}}",
                    "inputs": {"id": "{{steps.ack.id}}"},
                },
            ],
        )
        run = await start(client, "dispatch")
        await run_state(client, run, "waiting_callback")
        await request(
            client,
            "/verification-profiles/check",
            {**profile, "field_schema": {"required": ["other"]}},
            "PUT",
        )
    async with TestClient(TestServer(create_app(tmp_path)), headers=admin) as client:
        path = f"/v1/business/runs/{run}/steps/ack/callback"
        carrier = {"Authorization": "Bearer carrier-token"}
        assert (await client.get("/v1/business/routing", headers=carrier)).status == 403
        assert (
            await client.post(
                path, headers={"Authorization": "Bearer other-token"}, json={"id": "ref"}
            )
        ).status == 403
        assert (await client.post(path, headers=carrier, json={"id": "ref"})).status == 200
        done = await run_state(client, run, "completed")
        assert done["steps"][-1]["output"]["validation"]["revision"] == 1


async def test_outbox_independent_legs_and_recovery(client):
    await workflow(
        client,
        "source",
        [
            {
                "id": "send",
                "kind": "publish",
                "event_type": "customer.changed",
                "inputs": {"reference": "{{input.reference}}"},
            }
        ],
    )
    await workflow(client, "target", [{"id": "pass", "kind": "set"}], enabled=False)
    for kind, target in [("workflow", "target"), ("pipeline", "local-demo")]:
        await request(
            client,
            "/subscriptions/" + target,
            {"kind": kind, "target": target, "pattern": "customer.changed"},
            "PUT",
        )
    run = await start(client, "source")
    done = await run_state(client, run, "completed")
    key = done["steps"][0]["output"]["event_id"]

    def routes(data):
        return next(e["routes"] for e in data["events"] if e["id"] == key)

    result = await until(
        client,
        "/routing",
        lambda data: {r["state"] for r in routes(data)} == {"failed", "dispatched"},
    )
    failed = next(r for r in routes(result) if r["state"] == "failed")
    await workflow(client, "target", [{"id": "pass", "kind": "set"}])
    await request(client, "/routes/" + failed["id"] + "/retry", {})
    await until(
        client, "/routing", lambda data: all(r["state"] == "dispatched" for r in routes(data))
    )
    case = await request(client, "/cases/" + done["case_id"])
    assert len(case["runs"]) == 2 and len(case["deliveries"]) == 2
    await request(client, "/routes/" + failed["id"] + "/retry", {}, status=409)


async def test_private_destination_and_builtin_profile_protection(client):
    await request(
        client,
        "/v1/pipelines/private",
        {
            "id": "private",
            "name": "private",
            "destinations": [{"name": "a", "kind": "application"}],
        },
        "PUT",
        400,
    )
    await request(
        client,
        "/verification-profiles/invoice",
        {"name": "unsafe", "reference_field": "id", "field_schema": {}},
        "PUT",
        400,
    )
    await request(
        client,
        "/verification-profiles/remote",
        {
            "name": "remote",
            "reference_field": "id",
            "field_schema": {"$ref": "https://example.invalid/schema"},
        },
        "PUT",
        400,
    )


async def test_file_run_resumes_in_shared_ledger_and_links_receipts(tmp_path):
    async with TestClient(TestServer(create_app(tmp_path, durable_worker=False))) as client:
        created = await client.post("/api/runs", json={"source": "csv"})
        assert created.status == 201
        run = await created.json()
        assert run["ingested"] == 0
        assert (await request(client, "/workspace"))["file_count"] == 1
    async with TestClient(TestServer(create_app(tmp_path))) as client:
        async with asyncio.timeout(12):
            while True:
                data = await (await client.get("/api/runs/" + run["id"])).json()
                if data["state"] == "completed":
                    break
                await asyncio.sleep(0.1)
        assert data["success"] == 40
        overview = await request(client, "/workspace")
        assert overview["delivery_counts"] == {"succeeded": 40}
        assert sum(x for x, _ in overview["hourly"]) == 40
        assert (await request(client, "/activity?kind=file"))["items"][0]["id"] == run["id"]
        first = await request(client, "/activity")
        second = await request(client, "/activity?offset=40")
        assert first["more"] and len(second["items"]) == 1
        assert (await request(client, "/activity?kind=delivery"))["items"]
        events = await request(client, "/explorer?source=file-fanout&q=file.record")
        assert len(events["items"]) == 10
        detail = await request(client, "/explorer/" + events["items"][0]["id"])
        assert detail["file"]["run_id"] == run["id"]
        assert len(detail["deliveries"]) == len(detail["children"]) == 4
        child = await request(client, "/explorer/" + detail["children"][0]["id"])
        assert child["parent"] == detail["id"]
        assert len(child["deliveries"]) == 1
        page = await request(client, "/explorer")
        last = await request(client, "/explorer?before=" + str(page["next"]))
        assert len(page["items"]) == 40 and len(last["items"]) == 10
        assert not set(r["id"] for r in page["items"]) & set(r["id"] for r in last["items"])
        assert client.app[JOURNAL_KEY].verify()["ok"]


async def test_file_failure_and_replay_reference_same_job(client):
    res = await client.post(
        "/api/runs",
        json={
            "source": "upload",
            "file_format": "csv",
            "content": "id,name\n1,Test\n",
            "sinks": ["rest_api"],
            "error_rate": 1,
            "retries": 0,
        },
    )
    run = await res.json()
    path = "/api/runs/" + run["id"] + "/failures"
    async with asyncio.timeout(12):
        while True:
            failures = await (await client.get(path)).json()
            if failures["records"]:
                break
            await asyncio.sleep(0.1)
    job = failures["records"][0]["delivery_id"]
    await request(client, f"/v1/deliveries/{job}/replay", {"reason": "test replay"})
    await until(client, "/activity?kind=delivery", lambda d: d["items"][0]["state"] == "failed")
    record = (await (await client.get(path)).json())["records"][0]
    assert record["delivery_id"] == job
    assert record["error_metadata"]["attempts"] == 2


@pytest.mark.parametrize("kind", ["security", "shipment"])
async def test_tours_isolate_demo_data(client, kind):
    original = await request(client, "/workspace")
    await request(client, "/tour", {"kind": kind})
    await request(client, "/tour", {"kind": kind}, status=409)
    result = await until(client, "/tour", lambda s: s["state"] != "running")
    assert result["state"] == "completed", result.get("error")
    assert result["document"]["validation"]["valid"]
    assert all(d["state"] == "succeeded" for d in result["case"]["deliveries"])
    assert (await request(client, "/workspace")) == original
    assert not (await request(client, "/documents"))["documents"]


async def test_feedback_setup_requires_an_explicit_partner_and_service(client, monkeypatch):
    monkeypatch.delenv("PROVENANCEGUARD_REVIEW_TOKEN", raising=False)
    path = "/attachments/provenanceguard"
    await request(client, path, {"partner_id": "reviewer"}, status=400)
    await request(client, path, {"partner_id": "{{event.id}}"}, status=400)
    assert not (await request(client, "/routing"))["subscriptions"]
