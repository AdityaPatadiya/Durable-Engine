"""Warehouse receiving, invoice approval gates and immutable submission history."""

import asyncio
import json

import pytest_asyncio
from aiohttp import FormData
from aiohttp.test_utils import TestClient, TestServer

from durable_engine.dashboard.server import create_app
from durable_engine.durable.api import JOURNAL_KEY

ROOT = "/v1/business"
LINES = [
    {"sku": "A", "quantity": 4, "unit_price": "20.00"},
    {"sku": "B", "quantity": 1, "unit_price": "25.00"},
]


async def call(client, path, data=None, status=None, token=None):
    headers = {"Authorization": "Bearer " + token} if token else {}
    res = await client.request(
        "POST" if data is not None else "GET", ROOT + path, json=data, headers=headers
    )
    assert res.status in ([status] if status else [200, 201, 202]), (path, await res.text())
    return await res.json()


@pytest_asyncio.fixture
async def client(tmp_path, monkeypatch):
    monkeypatch.setenv("DURABLE_ENGINE_EXAMPLES", "0")
    async with TestClient(TestServer(create_app(tmp_path))) as c:
        await call(c, "/templates/supplier-invoice/install", {})
        yield c


def receipt(po="PO1", key="GRN-1", items=None, partner="acme"):
    return {
        "id": key,
        "po_number": po,
        "partner_id": partner,
        "items": items
        if items is not None
        else [{"sku": "A", "quantity": 4}, {"sku": "B", "quantity": 1}],
    }


async def request_invoice(client, ref="s1", po="PO1", partner="acme", create=True):
    if create:
        await call(
            client,
            "/purchase-orders",
            {"id": po, "partner_id": partner, "currency": "INR", "total": "105", "items": LINES},
        )
    run = await call(
        client,
        "/runs",
        {
            "workflow_id": "supplier-invoice",
            "input": {"reference": ref, "po_number": po, "partner_id": partner},
            "request_key": ref,
        },
    )
    async with asyncio.timeout(8):
        while True:
            case = await call(client, "/cases/" + run["case_id"])
            if case["requests"]:
                return case["requests"][0]
            await asyncio.sleep(0.04)


async def upload(client, req, number="INV-1", **overrides):
    data = {
        "invoice_number": number,
        "po_number": req["po_number"],
        "supplier_id": req["partner_id"],
        "currency": "INR",
        "total": "105.00",
        "items": LINES,
        **overrides,
    }
    form = FormData()
    for key in ("case_id", "partner_id", "request_id"):
        form.add_field(key, req["id"] if key == "request_id" else req[key])
    form.add_field(
        "file", json.dumps(data).encode(), filename="tax.json", content_type="application/json"
    )
    response = await client.post(ROOT + "/documents/upload", data=form)
    assert response.status == 201, await response.text()
    return await response.json()


def decision(doc, action="approve", **fields):
    return {
        "decision": action,
        "version": doc["version"],
        "note": "Verified quantities",
        "fields": {**doc["extracted"], **fields},
    }


def path(doc):
    return "/documents/" + doc["id"]


async def test_partial_receipts_void_and_invoice_gate(client):
    req = await request_invoice(client)
    doc = await upload(client, req)
    assert not doc["validation"]["valid"]
    await call(client, path(doc) + "/review", decision(doc), 400)
    first = receipt(items=[{"sku": "A", "quantity": 2}])
    part = await call(client, "/goods-receipts", first, 201)
    assert part["status"] == "partial" and part["items"][0]["remaining"] == 2
    assert (await call(client, "/goods-receipts", first, 200))["duplicate"]
    await call(client, "/goods-receipts", receipt(), 409)
    await call(client, "/goods-receipts", receipt(key="bad"), 400)
    await call(client, "/goods-receipts", receipt(key="bad", partner="other"), 400)
    for items in (
        [],
        [{"sku": "A", "quantity": 0}],
        [{"sku": "A", "quantity": True}],
        [{"sku": "Z", "quantity": 1}],
        [{"sku": "B", "quantity": 1}] * 2,
    ):
        await call(client, "/goods-receipts", receipt(key="invalid", items=items), 400)
    await call(client, path(doc) + "/review", decision(doc), 400)
    last = receipt(key="GRN-2", items=[{"sku": "A", "quantity": 2}, {"sku": "B", "quantity": 1}])
    await call(client, "/goods-receipts", last)
    report = await call(client, path(doc) + "/validate", {"fields": doc["extracted"]})
    assert report["valid"] and report["three_way"]["receipt_ids"] == ["GRN-1", "GRN-2"]
    void = "/goods-receipts/GRN-2/void"
    await call(client, void, {"reason": ""}, 400)
    changed = await call(client, void, {"reason": "Carrier correction"})
    assert changed["status"] == "partial" and changed["receipts"][1]["void_actor"]
    await call(client, path(doc) + "/review", decision(doc), 400)
    await call(client, "/goods-receipts", {**last, "id": "GRN-3"})
    assert (await call(client, "/documents"))["documents"][0]["validation"]["valid"]
    approved = await call(client, path(doc) + "/review", decision(doc))
    assert approved["validation"]["three_way"]["receipt_ids"] == ["GRN-1", "GRN-3"]
    await call(client, "/goods-receipts/GRN-3/void", {"reason": "Too late"}, 409)
    records = "/applications/local-accounts/records/invoices"
    async with asyncio.timeout(8):
        while True:
            if (await call(client, records))["records"]:
                break
            await asyncio.sleep(0.04)
    assert len((await call(client, records))["records"]) == 1
    assert client.app[JOURNAL_KEY].verify()["ok"]


async def test_duplicate_across_cases_rejected_copy_and_supplier_scope(client):
    req = await request_invoice(client)
    await call(client, "/goods-receipts", receipt())
    first = await upload(client, req)
    copy = await upload(client, req)
    assert "identical file" in copy["validation"]["duplicates"][0]["reasons"]
    await call(client, path(copy) + "/review", decision(copy, invoice_number="changed"), 400)
    await call(client, path(first) + "/review", decision(first, "reject"))
    assert (await call(client, path(copy)))["validation"]["valid"]
    await call(client, path(copy) + "/review", decision(copy))
    second = await request_invoice(client, "s2", "PO2")
    await call(client, "/goods-receipts", receipt("PO2", "GRN-2"))
    dup = await upload(client, second, " inv- 1 ")
    assert not dup["validation"]["valid"]
    assert dup["validation"]["duplicates"][0]["document_id"] == copy["id"]
    await call(client, path(dup) + "/review", decision(dup), 400)
    third = await request_invoice(client, "s3", "PO3", "independent")
    await call(client, "/goods-receipts", receipt("PO3", "GRN-3", partner="independent"))
    other = await upload(client, third)
    assert other["validation"]["valid"]
    await call(client, path(other) + "/review", decision(other))
    await call(client, path(other) + "/versions?baseline=" + copy["id"], status=404)


async def test_concurrent_approvals_bill_order_once(client):
    first = await request_invoice(client)
    second = await request_invoice(client, "s2", create=False)
    await call(client, "/goods-receipts", receipt())
    docs = [await upload(client, first, "A"), await upload(client, second, "B")]
    assert all(d["validation"]["valid"] for d in docs)
    responses = await asyncio.gather(
        *(client.post(ROOT + path(d) + "/review", json=decision(d)) for d in docs)
    )
    assert sorted(r.status for r in responses) == [200, 400]
    loser = docs[next(i for i, r in enumerate(responses) if r.status == 400)]
    report = (await call(client, path(loser)))["validation"]
    assert "order already billed" in report["duplicates"][0]["reasons"]


async def test_snapshot_diff_matches_sku_and_keeps_review_edits(client, tmp_path):
    req = await request_invoice(client)
    first = await upload(client, req, total="104")
    await call(client, path(first) + "/review", decision(first, "reject", date="2026-02-28"))
    second = await upload(client, req, items=LINES[::-1])
    history = await call(client, path(second) + "/versions")
    assert history["baseline"] == first["id"]
    assert history["changes"] == [
        {"path": ["total"], "before": "104", "after": "105.00", "kind": "changed"}
    ]
    edits = await call(client, path(first) + "/versions")
    assert edits["review_changes"][0]["path"] == ["date"]
    third = await upload(
        client,
        req,
        items=[{**LINES[0], "quantity": 3}, {"sku": "X", "unit_price": "1", "quantity": 1}],
    )
    compare = path(third) + "/versions?baseline=" + first["id"]
    diff = await call(client, compare)
    assert [r["kind"] for r in diff["changes"]] == ["changed", "removed", "added", "changed"]
    assert diff["changes"][0]["path"] == ["items", "A", "quantity"]
    async with TestClient(TestServer(create_app(tmp_path))) as after:
        assert await call(after, compare) == diff


async def test_receipt_permissions_and_portal_redaction(tmp_path, monkeypatch):
    accounts = []
    for role in ("partner", "operator", "viewer", "manager"):
        accounts.append(
            {
                "role": role,
                "token_env": role.upper() + "_PASS",
                "id": role,
                "partner_id": "acme" if role == "partner" else "",
            }
        )
        monkeypatch.setenv(role.upper() + "_PASS", "secret-" + role)
    monkeypatch.setenv("DURABLE_ENGINE_TOKEN", "admin-secret")
    monkeypatch.setenv("DURABLE_ENGINE_ACCOUNTS", json.dumps(accounts))
    async with TestClient(TestServer(create_app(tmp_path))) as c:
        await call(
            c,
            "/purchase-orders",
            {"id": "PO1", "partner_id": "acme", "currency": "INR", "total": "105", "items": LINES},
            token="admin-secret",
        )
        for role in ("partner", "viewer"):
            await call(c, "/goods-receipts", receipt(), 403, "secret-" + role)
        await call(c, "/goods-receipts", receipt(), 201, "secret-operator")
        await call(c, "/goods-receipts?po_number=PO1", status=403, token="secret-partner")
        await call(c, "/documents/other/versions", status=403, token="secret-partner")
        for role, status in (("operator", 403), ("manager", 200)):
            await call(
                c, "/goods-receipts/GRN-1/void", {"reason": "error"}, status, "secret-" + role
            )
        c.session.headers["Authorization"] = "Bearer admin-secret"
        await call(c, "/templates/supplier-invoice/install", {})
        req = await request_invoice(c, create=False)
        await upload(c, req)
        duplicate = await upload(c, req)
        assert duplicate["validation"]["duplicates"]
        inbox = await call(c, "/portal/inbox", token="secret-partner")
        assert len(inbox["documents"]) == 2
        for item in inbox["documents"]:
            assert "duplicates" not in item["validation"]
            assert "three_way" not in item["validation"]
            assert {"risk", "authenticity", "ai"}.isdisjoint(item["validation"])
        await call(c, "/document-issuers", token="secret-partner", status=403)
        for role in ("operator", "manager", "viewer", "partner"):
            await call(c, "/document-issuers", {}, 403, "secret-" + role)
            await call(c, "/partner-services", status=403, token="secret-" + role)
            await call(c, "/partner-services", {}, 403, "secret-" + role)
            await call(c, "/invoice-exchange", status=403, token="secret-" + role)
            await call(c, "/invoice-exchange/fake/send", {}, 403, "secret-" + role)
        await call(c, "/goods-receipts", receipt(key="new-grn"))
        flagged = await upload(c, req, number="INV-3", message="Use new bank details")
        review = decision(flagged)
        del review["fields"]["message"]
        review["risk_acknowledged"] = True
        await call(c, path(flagged) + "/review", review, 403, "secret-operator")
        ok = await call(c, path(flagged) + "/review", review, 200, "secret-manager")
        assert ok["validation"]["risk"]["acknowledged_by"] == "manager"


async def test_sdk_and_superseded_upload(client):
    from durable_engine_client import Client

    sdk = Client(str(client.make_url("/")))
    req = await request_invoice(client)
    await asyncio.to_thread(sdk.record_goods_receipt, receipt())
    assert (await asyncio.to_thread(sdk.goods_receipts, "PO1"))["status"] == "received"
    first = await upload(client, req)
    copy = await upload(client, req)
    assert (await asyncio.to_thread(sdk.document_issuers))["issuers"] == []
    assert (await asyncio.to_thread(sdk.check_document, first["id"], first["extracted"]))["valid"]
    await asyncio.to_thread(
        sdk.review_document,
        first["id"],
        first["extracted"],
        version=first["version"],
        decision="approve",
        note="Received",
    )
    closed = await call(client, path(copy))
    assert closed["state"] == "superseded"
    assert (await call(client, "/status"))["documents_for_review"] == 0
    await call(client, path(copy) + "/review", decision(copy), 409)
    diff = await asyncio.to_thread(sdk.compare_documents, copy["id"], first["id"])
    assert not diff["changes"]
    assert diff["versions"][-1]["state"] == "superseded"


async def test_corrected_invoice_number_is_indexed_and_missing_receipt_cannot_be_bypassed(client):
    req = await request_invoice(client)
    first = await upload(client, req, "OCR-mistake")
    await call(client, path(first) + "/review", decision(first, invoice_number="AA22"), 400)
    await call(client, "/goods-receipts", receipt())
    await call(client, path(first) + "/review", decision(first, total="105.01"), 400)
    await call(client, path(first) + "/review", decision(first, invoice_number="AA22"))
    second = await request_invoice(client, "s2", "PO2")
    await call(client, "/goods-receipts", receipt("PO2", "GRN-2"))
    original = await upload(client, second, "BB33")
    assert original["validation"]["valid"]
    await call(
        client, path(original) + "/review", decision(original, invoice_number=" aa 22 "), 400
    )
    assert (await call(client, path(original)))["state"] == "needs_review"


async def test_legacy_approval_blocks_reuse_without_fabricating_history(client):
    from durable_engine.business import payables

    req = await request_invoice(client)
    await call(client, "/goods-receipts", receipt())
    first = await upload(client, req)
    await call(client, path(first) + "/review", decision(first))
    with client.app[JOURNAL_KEY].transaction() as db:
        db.execute("DELETE FROM document_submissions")
        db.execute("DELETE FROM business_meta WHERE key='submission_snapshots'")
        payables.migrate(db)
        payables.migrate(db)
    history = await call(client, path(first) + "/versions")
    assert not history["versions"][0]["original_available"]
    duplicate = await upload(client, await request_invoice(client, "s2", create=False), "OTHER")
    assert duplicate["validation"]["duplicates"][0]["reasons"] == ["order already billed"]


async def submit_file(client, req, filename, content):
    form = FormData()
    for key in ("case_id", "partner_id", "request_id"):
        form.add_field(key, req["id"] if key == "request_id" else req[key])
    form.add_field("file", content, filename=filename)
    response = await client.post(ROOT + "/documents/upload", data=form)
    assert response.status == 201, await response.text()
    return await response.json()


async def test_signed_invoice_issuer_and_integrity(client):
    req = await request_invoice(client)
    await call(client, "/goods-receipts", receipt())
    from pathlib import Path
    from runpy import run_path

    example = Path(__file__).parents[2] / "examples/payables/create_signed_example.py"
    pem, pdf = await asyncio.to_thread(run_path(str(example))["signed_invoice"])
    doc = await submit_file(client, req, "bill.pdf", pdf)
    assert doc["validation"]["authenticity"]["state"] == "untrusted", doc["validation"]
    url = path(doc) + "/review"
    await call(client, url, decision(doc), 400)
    policy = {"partner_id": "acme", "require_signed": True, "version": 0}
    signers = "/document-issuers"
    await call(client, signers, {**policy, "certificate_pem": "invalid"}, 400)
    await call(client, signers, {**policy, "certificate_pem": pem})
    await call(client, signers, policy, 409)
    assert (await call(client, path(doc)))["validation"]["authenticity"]["state"] == "verified"
    await call(client, signers, {**policy, "enabled": False, "version": 1})
    await call(client, url, decision(doc), 400)
    await call(client, signers, {**policy, "version": 2})
    other = await upload(client, req, number="plain")
    assert other["validation"]["authenticity"]["blocked"]
    await call(client, path(other) + "/review", decision(other), 400)
    altered = pdf.replace(b"AC-54", b"AC-55")
    assert altered != pdf
    tampered = await submit_file(client, req, "edited.pdf", altered)
    assert tampered["validation"]["authenticity"]["state"] == "invalid"
    await call(
        client, path(tampered) + "/review", {**decision(tampered), "risk_acknowledged": True}, 400
    )
    assert (await call(client, url, decision(doc)))["state"] == "approved"


async def test_changed_account_requires_manager_acknowledgement(client):
    req = await request_invoice(client)
    await call(client, "/goods-receipts", receipt())
    doc = await upload(client, req, bank_account="1234567890")
    original = decision(doc)
    del original["fields"]["bank_account"]
    await call(client, path(doc) + "/review", original)
    req = await request_invoice(client, "s2", "PO2")
    await call(client, "/goods-receipts", receipt("PO2", "GRN-2"))
    doc = await upload(client, req, number="INV-2", bank_account="9876543210")
    assert doc["validation"]["risk"]["signals"][0]["code"] == "account_change"
    data = decision(doc)
    del data["fields"]["bank_account"]
    await call(client, path(doc) + "/review", data, 400)
    ok = await call(client, path(doc) + "/review", {**data, "risk_acknowledged": True})
    assert ok["validation"]["risk"]["acknowledged_by"]


async def test_ai_extraction_and_manual_fallback(client, monkeypatch, tmp_path):
    from durable_engine.business import invoice_ai

    req = await request_invoice(client)
    await call(client, "/goods-receipts", receipt())
    source = b"""Billing document reference: RM-207
Buyer order ID: PO1
Vendor code: acme
Billing currency: INR
Balance payable: INR 105.00
Units supplied | Material code | Description | Price per unit
4 | A | Paper | 20.00
1 | B | Carton | 25.00
"""
    if invoice_ai.ready():
        doc = await submit_file(client, req, "unusual.txt", source)
        assert doc["validation"]["valid"], doc["validation"]
        assert doc["extracted"]["items"] == LINES
        assert len(doc["validation"]["ai"]["suggestions"]) == 6
    monkeypatch.setenv("DURABLE_MODEL_DIR", str(tmp_path / "empty"))
    doc = await submit_file(client, req, "other.txt", source)
    assert doc["validation"]["ai"]["state"] == "unavailable"
    assert not doc["validation"]["valid"]


async def test_corrupted_archive_cannot_be_approved(client):
    req = await request_invoice(client)
    await call(client, "/goods-receipts", receipt())
    doc = await upload(client, req)
    journal = client.server.app[JOURNAL_KEY]
    with journal.lock:
        stored = journal.db.execute(
            "SELECT storage_name FROM documents WHERE id=?", (doc["id"],)
        ).fetchone()[0]
    (journal.directory / "documents" / stored).write_bytes(b"changed")
    await call(client, path(doc) + "/validate", {"fields": doc["extracted"]}, 400)
    await call(client, path(doc) + "/review", decision(doc), 400)
    assert (await call(client, path(doc) + "/review", decision(doc, "reject")))[
        "state"
    ] == "rejected"


async def test_similar_invoice_number_and_large_amount(client):
    for n in range(3):
        req = await request_invoice(client, f"ref{n}", f"PO{n}")
        await call(client, "/goods-receipts", receipt(f"PO{n}", f"GRN-{n}"))
        doc = await upload(client, req, number=f"AC-{n}")
        await call(client, path(doc) + "/review", decision(doc))
    req = await request_invoice(client, "new", "PO4")
    await call(client, "/goods-receipts", receipt("PO4", "GRN-4"))
    doc = await upload(client, req, number="AC.1")
    assert doc["validation"]["risk"]["signals"][0]["code"] == "near_duplicate"
    await call(client, path(doc) + "/review", decision(doc, invoice_number="edited"), 400)
    fields = {**doc["extracted"], "total": "500"}
    check = await call(client, path(doc) + "/validate", {"fields": fields})
    assert "unusual_amount" in {s["code"] for s in check["risk"]["signals"]}
