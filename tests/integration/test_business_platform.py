"""Product flows across routing, dependent actions, approvals, documents and sync."""

from __future__ import annotations

import asyncio
import json

import pytest
import pytest_asyncio
from aiohttp import FormData, web
from aiohttp.test_utils import TestClient, TestServer

from durable_engine.business.models import Workflow
from durable_engine.dashboard.server import create_app
from durable_engine.durable.api import JOURNAL_KEY
from durable_engine.durable.models import Destination, Event, Pipeline
from durable_engine.durable.rules import Condition


@pytest_asyncio.fixture
async def client(tmp_path):
    async with TestClient(TestServer(create_app(tmp_path))) as value:
        yield value


async def json_get(client, path):
    response = await client.get("/v1/business" + path)
    assert response.status == 200, await response.text()
    return await response.json()


async def sample_pdf(client):
    response = await client.get("/v1/business/samples/invoice.pdf")
    assert response.status == 200
    return await response.read()


async def install(client, identifier):
    response = await client.post("/v1/business/templates/" + identifier + "/install", json={})
    assert response.status == 200, await response.text()
    return (await response.json())["definition"]


async def start(client, identifier, data, key="test"):
    response = await client.post(
        "/v1/business/runs", json={"workflow_id": identifier, "input": data, "request_key": key}
    )
    assert response.status in (200, 202), await response.text()
    return await response.json()


async def state(client, identifier, expected):
    async with asyncio.timeout(12):
        while True:
            run = await json_get(client, "/runs/" + identifier)
            if run["state"] in expected:
                return run
            await asyncio.sleep(0.03)


async def test_automatic_small_order_and_derived_shipment_data(client):
    definition = await install(client, "order-fulfillment")
    data = definition["sample_input"]
    data["amount"] = 1000
    accepted = await start(client, definition["id"], data)
    run = await state(client, accepted["id"], {"completed", "attention"})
    assert run["state"] == "completed", run
    steps = {step["id"]: step for step in run["steps"]}
    assert steps["manager"]["state"] == "skipped"
    assert steps["ship"]["output"]["reservation_id"] == steps["reserve"]["output"]["reservation_id"]
    stock = await json_get(client, "/applications/local-warehouse/records/inventory")
    assert stock["records"][0]["data"]["quantity"] == 98
    assert (await start(client, definition["id"], data))["duplicate"]
    assert len((await json_get(client, "/cases"))["cases"]) == 1


async def test_manager_can_edit_and_approve_but_cannot_decide_twice(client):
    definition = await install(client, "order-fulfillment")
    accepted = await start(client, definition["id"], definition["sample_input"])
    await state(client, accepted["id"], {"waiting_approval"})
    approval = (await json_get(client, "/approvals"))["approvals"][0]
    response = await client.post(
        "/v1/business/approvals/" + approval["id"] + "/decide",
        json={
            "decision": "approve",
            "version": approval["version"],
            "changes": {"address": "Approved destination"},
            "note": "Delivery address verified",
        },
    )
    assert response.status == 200, await response.text()
    run = await state(client, accepted["id"], {"completed", "attention"})
    assert run["state"] == "completed"
    assert run["input"]["address"] != run["current_input"]["address"]
    assert (
        next(step for step in run["steps"] if step["id"] == "ship")["output"]["address"]
        == "Approved destination"
    )
    assert (
        await client.post(
            "/v1/business/approvals/" + approval["id"] + "/decide",
            json={"decision": "approve", "version": 1, "changes": {}, "note": "Second decision"},
        )
    ).status == 409
    case = await json_get(client, "/cases/" + accepted["case_id"])
    assert any(item["kind"] == "approval.approve" for item in case["timeline"])


async def test_rejection_prevents_stock_and_shipping_actions(client):
    definition = await install(client, "order-fulfillment")
    accepted = await start(client, definition["id"], definition["sample_input"])
    await state(client, accepted["id"], {"waiting_approval"})
    approval = (await json_get(client, "/approvals"))["approvals"][0]
    assert (
        await client.post(
            "/v1/business/approvals/" + approval["id"] + "/decide",
            json={
                "decision": "reject",
                "version": 1,
                "changes": {},
                "note": "Order canceled by purchaser",
            },
        )
    ).status == 200
    run = await state(client, accepted["id"], {"rejected"})
    assert next(step for step in run["steps"] if step["id"] == "reserve")["attempts"] == 0
    assert (await json_get(client, "/applications/local-warehouse/records/inventory"))["records"][
        0
    ]["data"]["quantity"] == 100


async def test_no_stock_routes_to_ticket_instead_of_shipment(client):
    definition = await install(client, "order-fulfillment")
    data = definition["sample_input"]
    data.update(amount=100, quantity=500)
    accepted = await start(client, definition["id"], data)
    run = await state(client, accepted["id"], {"completed", "attention"})
    assert run["state"] == "completed"
    assert next(step for step in run["steps"] if step["id"] == "ship")["state"] == "skipped"
    tickets = (await json_get(client, "/applications/local-ticketing/records/tickets"))["records"]
    assert len(tickets) == 1 and data["order_id"] in tickets[0]["data"]["title"]


async def test_event_acceptance_starts_matching_workflow_once(client):
    await install(client, "security-investigation")
    client.app[JOURNAL_KEY].put_pipeline(
        Pipeline(id="intellifim", name="Events", destinations=[Destination(name="archive")])
    )
    event = Event(
        id="source-one",
        source="urn:intellifim:test",
        type="intellifim.events.normalized",
        subject="host-a",
        data={"event_id": "event-a", "host_id": "host-a", "event_type": "file.modified"},
    )
    for _ in range(2):
        assert (
            await client.post("/v1/pipelines/intellifim/events", json=event.model_dump(mode="json"))
        ).status in (200, 202)
    async with asyncio.timeout(8):
        while not (await json_get(client, "/runs"))["runs"]:  # noqa: ASYNC110
            await asyncio.sleep(0.03)
    runs = (await json_get(client, "/runs"))["runs"]
    assert len(runs) == 1
    await state(client, runs[0]["id"], {"waiting_approval"})
    assert (
        len((await json_get(client, "/applications/local-ticketing/records/tickets"))["records"])
        == 1
    )


async def test_payload_rule_filters_actual_destination_jobs(client):
    journal = client.app[JOURNAL_KEY]
    journal.put_pipeline(
        Pipeline(
            id="conditional",
            name="Conditional routing",
            destinations=[
                Destination(name="all"),
                Destination(name="large", when=Condition(path="data.amount", op="gt", value=50000)),
            ],
        )
    )
    for identifier, amount, expected in [("small", 100, 1), ("large", 50001, 2)]:
        result = journal.accept(
            "conditional",
            Event(id=identifier, source="urn:test", type="order", data={"amount": amount}),
        )
        assert len(result["deliveries"]) == expected
    assert journal.verify()["ok"]


async def test_invoice_pdf_exchange_requires_matching_review_before_accounts(client):
    definition = await install(client, "supplier-invoice")
    accepted = await start(client, definition["id"], definition["sample_input"])
    await state(client, accepted["id"], {"waiting_document"})
    case = await json_get(client, "/cases/" + accepted["case_id"])
    request = case["requests"][0]
    form = FormData()
    form.add_field("case_id", case["id"])
    form.add_field("partner_id", "supplier-a")
    form.add_field("request_id", request["id"])
    form.add_field(
        "file", await sample_pdf(client), filename="invoice.pdf", content_type="application/pdf"
    )
    response = await client.post("/v1/business/documents/upload", data=form)
    assert response.status == 201, await response.text()
    doc = await response.json()
    assert doc["validation"]["valid"], doc
    assert doc["state"] == "needs_review"
    assert not (await json_get(client, "/applications/local-accounts/records/invoices"))["records"]
    response = await client.post(
        "/v1/business/documents/" + doc["id"] + "/review",
        json={
            "decision": "approve",
            "fields": doc["extracted"],
            "version": doc["version"],
            "note": "Invoice and purchase order match",
        },
    )
    assert response.status == 200, await response.text()
    run = await state(client, accepted["id"], {"completed", "attention"})
    assert run["state"] == "completed", run
    invoices = (await json_get(client, "/applications/local-accounts/records/invoices"))["records"]
    assert invoices[0]["data"]["po_number"] == "PO-AMD-260841"
    download = await client.get("/v1/business/documents/" + doc["id"] + "/download")
    assert (await download.read()).startswith(b"%PDF")


async def test_wrong_invoice_amount_cannot_be_approved(client):
    definition = await install(client, "supplier-invoice")
    accepted = await start(client, definition["id"], definition["sample_input"])
    await state(client, accepted["id"], {"waiting_document"})
    request = (await json_get(client, "/cases/" + accepted["case_id"]))["requests"][0]
    data = {
        "invoice_number": "BAD",
        "po_number": "PO-AMD-260841",
        "supplier_id": "supplier-a",
        "currency": "INR",
        "total": "1",
        "items": (await json_get(client, "/purchase-orders"))["purchase_orders"][0]["items"],
    }
    form = FormData()
    form.add_field("case_id", accepted["case_id"])
    form.add_field("partner_id", "supplier-a")
    form.add_field("request_id", request["id"])
    form.add_field(
        "file", json.dumps(data).encode(), filename="invoice.json", content_type="application/json"
    )
    doc = await (await client.post("/v1/business/documents/upload", data=form)).json()
    assert not doc["validation"]["valid"]
    response = await client.post(
        "/v1/business/documents/" + doc["id"] + "/review",
        json={"decision": "approve", "fields": data, "version": 1, "note": "Attempted approval"},
    )
    assert response.status == 400
    assert (await json_get(client, "/runs/" + accepted["id"]))["state"] == "waiting_document"


async def test_two_way_sync_preview_apply_and_conflict_review(client):
    await install(client, "warehouse-storefront")
    response = await client.post(
        "/v1/business/synchronizations/warehouse-storefront/run", json={"dry_run": True}
    )
    accepted = await response.json()
    assert response.status == 202, accepted
    async with asyncio.timeout(8):
        while True:
            run = await json_get(client, "/sync-runs/" + accepted["id"])
            if run["state"] != "queued" and run["state"] != "running":
                break
            await asyncio.sleep(0.03)
    assert run["state"] == "preview", run
    assert len(run["plan"]) == 2 and len(run["conflicts"]) == 1
    assert (await json_get(client, "/applications/local-storefront/records/products"))["records"][
        0
    ]["data"]["stock"] == 20
    assert (
        await client.post("/v1/business/sync-runs/" + run["id"] + "/apply", json={})
    ).status == 200
    async with asyncio.timeout(8):
        while (run := await json_get(client, "/sync-runs/" + accepted["id"]))["state"] not in {  # noqa: ASYNC110
            "completed",
            "conflicts",
            "attention",
        }:
            await asyncio.sleep(0.03)
    assert run["state"] == "conflicts", run
    assert (await json_get(client, "/applications/local-storefront/records/products"))["records"][
        0
    ]["data"]["stock"] == 100
    assert (await json_get(client, "/applications/local-warehouse/records/inventory"))["records"][
        0
    ]["data"]["price"] == 29950
    conflict = run["conflicts"][0]
    response = await client.post(
        "/v1/business/sync-conflicts/" + conflict["id"] + "/resolve",
        json={"side": "right", "note": "Storefront owns the reviewed product name"},
    )
    assert response.status == 200, await response.text()
    assert (await json_get(client, "/sync-runs/" + run["id"]))["state"] == "completed"


async def test_partner_and_manager_accounts_are_scoped(tmp_path, monkeypatch):
    monkeypatch.setenv("DURABLE_ENGINE_TOKEN", "admin-test-token")
    monkeypatch.setenv("MANAGER_TEST_TOKEN", "manager-test-token")
    monkeypatch.setenv("PARTNER_TEST_TOKEN", "partner-test-token")
    monkeypatch.setenv(
        "DURABLE_ENGINE_ACCOUNTS",
        json.dumps(
            [
                {"id": "manager", "role": "manager", "token_env": "MANAGER_TEST_TOKEN"},
                {
                    "id": "supplier",
                    "role": "partner",
                    "partner_id": "supplier-b",
                    "token_env": "PARTNER_TEST_TOKEN",
                },
            ]
        ),
    )
    async with TestClient(TestServer(create_app(tmp_path))) as client:
        manager = {"Authorization": "Bearer manager-test-token"}
        partner = {"Authorization": "Bearer partner-test-token"}
        assert (await client.get("/v1/business/status", headers=manager)).status == 200
        assert (
            await client.put("/v1/business/workflows/anything", json={}, headers=manager)
        ).status == 403
        assert (await client.get("/v1/business/cases", headers=partner)).status == 403
        response = await client.get(
            "/v1/business/portal/inbox?partner_id=supplier-a", headers=partner
        )
        assert (await response.json())["partner_id"] == "supplier-b"
        assert (await client.get("/v1/status", headers=partner)).status == 403


async def test_cycles_and_non_dependency_bindings_are_rejected(client):
    base = await install(client, "order-fulfillment")
    base.pop("revision")
    broken = json.loads(json.dumps(base))
    broken["steps"][0]["depends_on"] = ["notify"]
    with pytest.raises(ValueError, match="cycle"):
        Workflow.model_validate(broken)
    broken = json.loads(json.dumps(base))
    broken["steps"][0] = {
        "id": "bad",
        "name": "bad",
        "kind": "set",
        "inputs": {"v": "{{steps.ship.status}}"},
    }
    with pytest.raises(ValueError):
        Workflow.model_validate(broken)


async def test_real_http_steps_pass_results_and_honor_secret_references(client, monkeypatch):
    received = []
    monkeypatch.setenv("BUSINESS_RECEIVER_TEST_TOKEN", "test-receiver-secret")

    async def receiver(request):
        body = await request.json()
        assert request.headers["Authorization"] == "Bearer test-receiver-secret"
        assert request.headers["Idempotency-Key"]
        received.append((request.path, body))
        return web.json_response({"reservation_id": "HTTP-RES-42", "echo": body})

    app = web.Application()
    app.router.add_post("/{path:.*}", receiver)
    async with TestServer(app) as destination:
        connection = {
            "id": "http-warehouse",
            "name": "External warehouse",
            "kind": "http",
            "profile": "warehouse",
            "base_url": str(destination.make_url("")).rstrip("/"),
            "token_env": "BUSINESS_RECEIVER_TEST_TOKEN",
        }
        response = await client.put("/v1/business/applications/http-warehouse", json=connection)
        assert response.status == 200, await response.text()
        definition = await install(client, "order-fulfillment")
        response = await client.post(
            "/v1/business/templates/order-fulfillment/install",
            json={"connections": {"local-logistics": "http-warehouse"}},
        )
        assert response.status == 400  # incompatible action is rejected during setup
        definition["steps"] = [
            {
                "id": "reserve",
                "name": "Reserve externally",
                "kind": "action",
                "connection": "http-warehouse",
                "operation": "stock.reserve",
                "inputs": {"sku": "{{input.sku}}", "quantity": "{{input.quantity}}"},
            },
            {
                "id": "ship",
                "name": "Ship reservation",
                "kind": "action",
                "depends_on": ["reserve"],
                "connection": "local-logistics",
                "operation": "shipment.create",
                "inputs": {
                    "order_id": "{{input.order_id}}",
                    "reservation_id": "{{steps.reserve.reservation_id}}",
                    "address": "{{input.address}}",
                },
            },
        ]
        definition.pop("revision")
        assert (
            await client.put("/v1/business/workflows/order-fulfillment", json=definition)
        ).status == 200
        accepted = await start(client, "order-fulfillment", definition["sample_input"])
        run = await state(client, accepted["id"], {"completed", "attention"})
        assert run["state"] == "completed", run
        assert run["steps"][1]["output"]["reservation_id"] == "HTTP-RES-42"
        assert received == [("/actions/stock.reserve", {"sku": "BC-2D-4500", "quantity": 2})]


async def test_github_template_selection_uses_issue_contract(client):
    received = []

    async def github(request):
        received.append(await request.json())
        return web.json_response(
            {"number": 42, "html_url": "https://example.test/issues/42", "state": "open"},
            status=201,
        )

    app = web.Application()
    app.router.add_post("/repos/acme/security/issues", github)
    async with TestServer(app) as destination:
        response = await client.put(
            "/v1/business/applications/github-test",
            json={
                "id": "github-test",
                "name": "Test GitHub",
                "kind": "http",
                "profile": "github",
                "base_url": str(destination.make_url("")).rstrip("/"),
                "settings": {"owner": "acme", "repo": "security"},
            },
        )
        assert response.status == 200
        response = await client.post(
            "/v1/business/templates/security-investigation/install",
            json={"connections": {"local-ticketing": "github-test"}},
        )
        assert response.status == 200, await response.text()
        definition = (await response.json())["definition"]
        accepted = await start(client, definition["id"], definition["sample_input"])
        await state(client, accepted["id"], {"waiting_approval"})
        approval = (await json_get(client, "/approvals"))["approvals"][0]
        assert "42" in approval["title"]
        assert set(received[0]) == {"title", "body"}


async def test_workflow_and_connection_edits_do_not_rewrite_pending_run(client):
    definition = await install(client, "order-fulfillment")
    data = {**definition["sample_input"], "amount": 75000}
    accepted = await start(client, definition["id"], data)
    await state(client, accepted["id"], {"waiting_approval"})
    definition.pop("revision")
    definition["steps"] = [
        {
            "id": "changed",
            "name": "Different future run",
            "kind": "set",
            "inputs": {"value": "changed"},
        }
    ]
    assert (
        await client.put("/v1/business/workflows/order-fulfillment", json=definition)
    ).status == 200
    connection = await json_get(client, "/applications/local-logistics")
    connection.pop("revision")
    connection["enabled"] = False
    assert (
        await client.put("/v1/business/applications/local-logistics", json=connection)
    ).status == 200
    approval = (await json_get(client, "/approvals"))["approvals"][0]
    response = await client.post(
        "/v1/business/approvals/" + approval["id"] + "/decide",
        json={
            "decision": "approve",
            "changes": {},
            "note": "Original reviewed revision",
            "version": 1,
        },
    )
    assert response.status == 200
    run = await state(client, accepted["id"], {"completed", "attention"})
    assert run["state"] == "completed" and any(step["id"] == "ship" for step in run["steps"])


async def test_bad_schema_and_undeclared_approval_edits_are_rejected(client):
    definition = await install(client, "order-fulfillment")
    definition.pop("revision")
    invalid = {**definition, "input_schema": {"type": "not-a-json-schema-type"}}
    response = await client.put("/v1/business/workflows/order-fulfillment", json=invalid)
    assert response.status == 400
    accepted = await start(
        client, definition["id"], {**definition["sample_input"], "amount": 75000}
    )
    await state(client, accepted["id"], {"waiting_approval"})
    approval = (await json_get(client, "/approvals"))["approvals"][0]
    response = await client.post(
        "/v1/business/approvals/" + approval["id"] + "/decide",
        json={
            "version": 1,
            "decision": "approve",
            "changes": {"sku": "OTHER"},
            "note": "Attempt undeclared change",
        },
    )
    assert response.status == 400
    assert (await json_get(client, "/runs/" + accepted["id"]))["state"] == "waiting_approval"


async def test_separate_worker_process_advances_business_workflows(tmp_path):
    import sys

    async with TestClient(TestServer(create_app(tmp_path, durable_worker=False))) as client:
        definition = await install(client, "order-fulfillment")
        accepted = await start(
            client, definition["id"], {**definition["sample_input"], "amount": 1000}
        )
        process = await asyncio.create_subprocess_exec(
            sys.executable,
            "-m",
            "durable_engine",
            "worker",
            "--data-dir",
            str(tmp_path / "platform"),
            "--drain",
            "--timeout",
            "10",
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
        )
        stdout, stderr = await asyncio.wait_for(process.communicate(), timeout=15)
        assert process.returncode == 0, (stdout, stderr)
        assert (await json_get(client, "/runs/" + accepted["id"]))["state"] == "completed"


async def test_business_openapi_describes_installed_routes(client):
    response = await client.get("/v1/openapi.json")
    spec = await response.json()
    for resource in client.server.app.router.resources():
        path = resource.canonical
        if not path.startswith("/v1/business"):
            continue
        if "{kind}" in path:
            continue
        assert path in spec["paths"], path
        for route in resource:
            if route.method != "HEAD":
                assert route.method.lower() in spec["paths"][path]


def test_conditions_use_types_and_missing_values_safely():
    assert Condition(path="input.amount", op="gt", value=50000).matches(
        {"input": {"amount": 75000}}
    )
    assert not Condition(path="input.amount", op="gt", value=0).matches({"input": {"amount": True}})
    assert not Condition(path="input.x", op="contains", value={}).matches({"input": {"x": "hello"}})
    assert Condition(path="input.x", op="exists", value=False).matches({"input": {}})


async def test_independent_sdk_can_start_track_and_annotate_case(client):
    from durable_engine_client import Client

    definition = await install(client, "order-fulfillment")
    sdk = Client(str(client.make_url("")).rstrip("/"))
    data = {**definition["sample_input"], "amount": 1000}
    first = await asyncio.to_thread(
        sdk.start_workflow, definition["id"], data, request_key="sdk-order-1"
    )
    second = await asyncio.to_thread(
        sdk.start_workflow, definition["id"], data, request_key="sdk-order-1"
    )
    assert first["id"] == second["id"] and second["duplicate"]
    await state(client, first["id"], {"completed"})
    assert (await asyncio.to_thread(sdk.workflow_run, first["id"]))["state"] == "completed"
    await asyncio.to_thread(
        sdk.add_case_note, first["case_id"], "Confirmed from the independent SDK"
    )
    case = await asyncio.to_thread(sdk.business_case, first["case_id"])
    assert any(
        item["body"].get("text") == "Confirmed from the independent SDK"
        for item in case["timeline"]
    )


async def test_partner_cannot_read_download_or_upload_to_another_supplier(tmp_path, monkeypatch):
    monkeypatch.setenv("DURABLE_ENGINE_TOKEN", "admin-test-token")
    monkeypatch.setenv("PARTNER_ISOLATION_TOKEN", "partner-isolation-token")
    monkeypatch.setenv(
        "DURABLE_ENGINE_ACCOUNTS",
        json.dumps(
            [
                {
                    "id": "other-supplier",
                    "role": "partner",
                    "partner_id": "supplier-b",
                    "token_env": "PARTNER_ISOLATION_TOKEN",
                }
            ]
        ),
    )
    async with TestClient(TestServer(create_app(tmp_path))) as client:
        client.session.headers["Authorization"] = "Bearer admin-test-token"
        definition = await install(client, "supplier-invoice")
        accepted = await start(client, definition["id"], definition["sample_input"])
        await state(client, accepted["id"], {"waiting_document"})
        case = await json_get(client, "/cases/" + accepted["case_id"])
        form = FormData()
        form.add_field("case_id", case["id"])
        form.add_field("partner_id", "supplier-a")
        form.add_field("request_id", case["requests"][0]["id"])
        form.add_field(
            "file", await sample_pdf(client), filename="invoice.pdf", content_type="application/pdf"
        )
        response = await client.post("/v1/business/documents/upload", data=form)
        assert response.status == 201
        doc = await response.json()
        client.session.headers["Authorization"] = "Bearer partner-isolation-token"
        for suffix in ("", "/download"):
            response = await client.get("/v1/business/portal/documents/" + doc["id"] + suffix)
            assert response.status == 404
        form = FormData()
        form.add_field("case_id", case["id"])
        form.add_field("partner_id", "supplier-a")  # token identity takes priority
        form.add_field("file", b"invoice", filename="invoice.txt", content_type="text/plain")
        response = await client.post("/v1/business/portal/upload", data=form)
        assert response.status == 404
        assert not (await json_get(client, "/portal/inbox"))["documents"]


async def test_document_corrected_fields_can_be_checked_before_review(client):
    definition = await install(client, "supplier-invoice")
    accepted = await start(client, definition["id"], definition["sample_input"])
    await state(client, accepted["id"], {"waiting_document"})
    case = await json_get(client, "/cases/" + accepted["case_id"])
    form = FormData()
    form.add_field("case_id", case["id"])
    form.add_field("partner_id", "supplier-a")
    form.add_field("request_id", case["requests"][0]["id"])
    form.add_field(
        "file", await sample_pdf(client), filename="invoice.pdf", content_type="application/pdf"
    )
    doc = await (await client.post("/v1/business/documents/upload", data=form)).json()
    fields = {**doc["extracted"], "total": "999"}
    response = await client.post(
        "/v1/business/documents/" + doc["id"] + "/validate", json={"fields": fields}
    )
    assert response.status == 200 and not (await response.json())["valid"]
    response = await client.post(
        "/v1/business/documents/" + doc["id"] + "/validate", json={"fields": doc["extracted"]}
    )
    assert (await response.json())["valid"]
    assert (await json_get(client, "/documents/" + doc["id"]))["state"] == "needs_review"


async def sync_state(client, identifier, expected):
    async with asyncio.timeout(10):
        while True:
            run = await json_get(client, "/sync-runs/" + identifier)
            if run["state"] in expected:
                return run
            await asyncio.sleep(0.03)


async def test_equal_synced_values_create_no_write_back_loop(client):
    await install(client, "warehouse-storefront")
    response = await client.post(
        "/v1/business/synchronizations/warehouse-storefront/run", json={"dry_run": False}
    )
    first = await sync_state(client, (await response.json())["id"], {"conflicts"})
    conflict = first["conflicts"][0]
    response = await client.post(
        "/v1/business/sync-conflicts/" + conflict["id"] + "/resolve",
        json={"side": "left", "note": "Reviewed warehouse name"},
    )
    assert response.status == 200
    response = await client.post(
        "/v1/business/synchronizations/warehouse-storefront/run", json={"dry_run": True}
    )
    second = await sync_state(client, (await response.json())["id"], {"preview"})
    assert second["plan"] == [] and second["conflicts"] == []
    case = await json_get(client, "/cases/" + conflict["case_id"])
    assert case["state"] == "completed"


async def test_stale_sync_preview_preserves_the_newer_application_edit(client):
    definition = await install(client, "warehouse-storefront")
    definition.pop("revision")
    definition["fields"] = [{"left": "quantity", "right": "stock", "owner": "left"}]
    assert (
        await client.put("/v1/business/synchronizations/warehouse-storefront", json=definition)
    ).status == 200
    response = await client.post(
        "/v1/business/synchronizations/warehouse-storefront/run", json={"dry_run": True}
    )
    preview = await sync_state(client, (await response.json())["id"], {"preview"})
    target = (await json_get(client, "/applications/local-storefront/records/products"))["records"][
        0
    ]
    response = await client.put(
        "/v1/business/applications/local-storefront/records/products/BC-2D-4500",
        json={"data": {**target["data"], "stock": 999}, "expected_version": target["version"]},
    )
    assert response.status == 200
    assert (
        await client.post("/v1/business/sync-runs/" + preview["id"] + "/apply", json={})
    ).status == 200
    await sync_state(client, preview["id"], {"attention"})
    assert (await json_get(client, "/applications/local-storefront/records/products"))["records"][
        0
    ]["data"]["stock"] == 999


async def test_saved_template_is_independent_persistent_and_manual(tmp_path):
    async with TestClient(TestServer(create_app(tmp_path))) as client:
        original = await install(client, "order-fulfillment")
        body = {
            "workflow_id": original["id"],
            "revision": original.pop("revision"),
            "name": "Trade counter orders",
            "id": "counter-orders",
        }
        path = "/v1/business/templates"
        assert (await client.post(path, json=body)).status == 201
        assert (await client.post(path, json=body)).status == 409
        original["steps"][0]["condition"]["value"] = 90000
        assert (
            await client.put("/v1/business/workflows/order-fulfillment", json=original)
        ).status == 200
        assert (await client.post(path, json={**body, "id": "stale"})).status == 409
    async with TestClient(TestServer(create_app(tmp_path))) as client:
        shelf = (await json_get(client, "/templates"))["templates"]
        assert len(shelf) == 6
        assert shelf[-1]["source"] == "workspace"
        copied = await install(client, "counter-orders")
        assert copied["name"] == "Trade counter orders"
        assert copied["trigger"] is None
        assert copied["steps"][0]["condition"]["value"] == 50000
        assert (await json_get(client, "/workflows/order-fulfillment"))["revision"] == 2
        assert len((await json_get(client, "/purchase-orders"))["purchase_orders"]) == 1


async def test_workspace_without_fictional_records(tmp_path, monkeypatch):
    monkeypatch.setenv("DURABLE_ENGINE_EXAMPLES", "0")
    async with TestClient(TestServer(create_app(tmp_path))) as client:
        shelf = await json_get(client, "/templates")
        assert len(shelf["templates"]) == 5 and not shelf["example"]
        assert not (await install(client, "order-fulfillment"))["sample_input"]
        assert not (await json_get(client, "/applications/local-warehouse/records/inventory"))[
            "records"
        ]
        assert not (await json_get(client, "/purchase-orders"))["purchase_orders"]
        assert (await client.get("/v1/business/samples/invoice.pdf")).status == 404
        po = {
            "id": "PO-8125",
            "partner_id": "westline",
            "total": "500",
            "currency": "INR",
            "items": [{"sku": "CABLE", "quantity": 2, "unit_price": "250"}],
        }
        assert (await client.post("/v1/business/purchase-orders", json=po)).status == 201
    monkeypatch.delenv("DURABLE_ENGINE_EXAMPLES")
    async with TestClient(TestServer(create_app(tmp_path))) as client:
        assert (await json_get(client, "/purchase-orders"))["purchase_orders"] == [po]
        assert not (await json_get(client, "/templates"))["example"]


async def test_legacy_workspace_with_own_inventory_skips_examples(tmp_path):
    from durable_engine.business.connectors import put_record
    from durable_engine.business.store import BusinessStore
    from durable_engine.durable.store import Journal

    journal = Journal(tmp_path / "platform")
    try:
        BusinessStore(journal)
        with journal.transaction() as db:
            db.execute("INSERT INTO business_meta VALUES ('demo_seeded','1')")
            put_record(
                db,
                "local-warehouse",
                "inventory",
                "BC-2D-4500",
                {"sku": "BC-2D-4500", "quantity": 42, "price": 545},
                0,
            )
    finally:
        journal.close()
    async with TestClient(TestServer(create_app(tmp_path))) as client:
        shelf = await json_get(client, "/templates")
        assert len(shelf["templates"]) == 5 and not shelf["example"]
        assert not (await json_get(client, "/purchase-orders"))["purchase_orders"]
        inventory = await json_get(client, "/applications/local-warehouse/records/inventory")
        assert len(inventory["records"]) == 1
        assert inventory["records"][0]["data"]["quantity"] == 42
        assert inventory["records"][0]["version"] == 1
