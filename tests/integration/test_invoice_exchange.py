"""Invoice exchange checks use an in-process ERP transport with no network access."""

from pathlib import Path

import httpx
import pytest
from test_payables import (
    call,
    decision,
    path,
    receipt,
    request_invoice,
    submit_file,
)
from test_payables import (
    client as client,
)

from durable_engine.business import edi
from durable_engine.durable.api import JOURNAL_KEY

ROOT = "/invoice-exchange"
SAMPLE = (Path(__file__).parents[2] / "examples/payables/rivermill.edi").read_bytes()


async def submitted(client):
    req = await request_invoice(client)
    await call(client, "/goods-receipts", receipt())
    raw = SAMPLE.replace(b"rivermill", b"acme").replace(b"PO-751", b"PO1")
    raw = raw.replace(b"ROLL-4", b"A").replace(b"BOX-5", b"B").replace(b"47:10", b"47:4")
    raw = (
        raw.replace(b"100.00", b"20.00").replace(b"1500.00", b"105.00").replace(b"500.00", b"25.00")
    )
    return await submit_file(client, req, "invoice.edi", raw)


def test_edi_controls():
    data = SAMPLE.decode()
    assert edi.parse(data)["supplier_id"] == "rivermill"
    for altered in (
        data.replace("UNT+16", "UNT+15"),
        data.replace("77:1500", "77:1501"),
        data.replace("BY+buyer", "BY+someone"),
        data.replace("UNZ+1", "UNZ+2"),
        data.replace("47:10", "47:0"),
        data + "ABC'",
        data[:-3],
    ):
        with pytest.raises(ValueError):
            edi.parse(altered)
    assert edi.parse(data.replace("ROLL-4", "A?+B?:C??D?'E"))["items"][0]["sku"] == "A+B:C?D'E"


async def test_approved_only_roundtrip_and_offline(client):
    doc = await submitted(client)
    url = ROOT + "/" + doc["id"]
    body = {"provider": "edifact", "party": "buyer01"}
    await call(client, url + "/preview", body, 400)
    assert not (await call(client, ROOT))["invoices"]
    await call(client, path(doc) + "/review", decision(doc))
    res = await call(client, url + "/preview", body)
    assert edi.parse(res["payload"]) == doc["extracted"]
    body = {"provider": "tally", "party": "A & B", "account": "Purchases"}
    res = await call(client, url + "/preview", body)
    assert "A &amp; B" in res["payload"] and "-105.00" in res["payload"]
    await call(client, url + "/send", {**body, "digest": res["digest"]}, 400)


def setup(monkeypatch, provider, response):
    for key, value in {
        "SAP_URL": "https://sap.example/b1s/v2",
        "SAP_COMPANY": "test",
        "SAP_USER": "api",
        "SAP_PASSWORD": "secret",
        "TALLY_URL": "http://localhost:9000",
        "TALLY_COMPANY": "company",
        "ZOHO_ORG": "678",
        "ZOHO_TOKEN": "token",
        provider.upper() + "_CURRENCY": "INR",
    }.items():
        monkeypatch.setenv("DURABLE_" + key, value)
    posts = []

    def handle(request):
        if request.url.path.endswith("/Login"):
            return httpx.Response(200, json={"SessionId": "sample-session"})
        posts.append(request)
        if response == "timeout":
            raise httpx.ReadTimeout("unknown")
        if provider == "sap":
            return httpx.Response(201, json={"DocEntry": 123})
        if provider == "tally":
            return httpx.Response(
                200,
                text="<RESPONSE><CREATED>1</CREATED><ERRORS>0</ERRORS><LASTVCHID>123</LASTVCHID></RESPONSE>",
            )
        return httpx.Response(201, json={"code": 0, "bill": {"bill_id": "123"}})

    cls = httpx.AsyncClient
    monkeypatch.setattr(
        httpx, "AsyncClient", lambda **kwargs: cls(transport=httpx.MockTransport(handle), **kwargs)
    )
    return posts


@pytest.mark.parametrize("provider", ["sap", "zoho", "tally"])
async def test_post_once(client, monkeypatch, provider):
    posts = setup(monkeypatch, provider, "ok")
    doc = await submitted(client)
    await call(client, path(doc) + "/review", decision(doc))
    url = ROOT + "/" + doc["id"]
    body = {"provider": provider, "party": "100", "account": "200"}
    preview = await call(client, url + "/preview", body)
    body["digest"] = preview["digest"]
    await call(client, url + "/send", {**body, "party": "999"}, 409)
    ok = await call(client, url + "/send", body)
    assert ok["state"] == "sent" and ok["detail"] == "123"
    await call(client, url + "/send", body, 409)
    assert len(posts) == 1 and posts[0].content.decode() == preview["payload"]
    if provider == "sap":
        assert posts[0].headers["cookie"] == "B1SESSION=sample-session"
    if provider == "zoho":
        assert posts[0].headers["Authorization"] == "Zoho-oauthtoken token"
    assert client.app[JOURNAL_KEY].verify()["ok"]


async def test_reconcile_posting(client, monkeypatch):
    setup(monkeypatch, "sap", "timeout")
    doc = await submitted(client)
    await call(client, path(doc) + "/review", decision(doc))
    url = ROOT + "/" + doc["id"]
    body = {"provider": "sap", "party": "100"}
    body["digest"] = (await call(client, url + "/preview", body))["digest"]
    result = await call(client, url + "/send", body)
    assert result["state"] == "uncertain"
    await call(client, url + "/send", body, 409)
    await call(
        client,
        ROOT + "/" + result["id"] + "/reconcile",
        {"posted": True, "evidence": "SAP entry 22"},
    )
    await call(client, url + "/send", body, 409)
