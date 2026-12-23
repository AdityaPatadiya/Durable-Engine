"""Isolated partner email and GST integration tests. No external accounts required."""

import asyncio
import json
import ssl
from datetime import UTC, datetime, timedelta
from email import policy
from email.message import EmailMessage
from email.parser import BytesParser
from ipaddress import ip_address

import httpx
from cryptography import x509
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import rsa
from test_payables import (
    LINES,
    ROOT,
    call,
    decision,
    path,
    receipt,
    request_invoice,
    upload,
)
from test_payables import (
    client as client,
)

from durable_engine.business import mail_worker, partner_services
from durable_engine.durable.api import JOURNAL_KEY

SERVICES = "/partner-services"
GST = "27ABCDE1234F1Z0"
PARTNER = {
    "partner_id": "acme",
    "email": "supplier@example.test",
    "send_decisions": True,
    "receive_email": True,
    "version": 0,
}


def email(subject="Invoice [PO: PO1]", sender=PARTNER["email"], copies=1):
    msg = EmailMessage()
    msg["From"] = sender
    msg["Reply-To"] = "somebody-else@example.test"
    msg["Subject"] = subject
    msg.set_content("Attached.")
    for _ in range(copies):
        data = {
            "invoice_number": "INV1",
            "po_number": "PO1",
            "supplier_id": "acme",
            "currency": "INR",
            "total": "105.00",
            "items": LINES,
            "supplier_gstin": GST,
        }
        msg.add_attachment(
            json.dumps(data).encode(),
            maintype="application",
            subtype="json",
            filename="../invoice.json",
        )
    return msg.as_bytes(policy=policy.SMTP)


async def submit(client, raw):
    res = await client.post(
        ROOT + SERVICES + "/import", data=raw, headers={"Content-Type": "message/rfc822"}
    )
    assert res.status == 200, await res.text()
    return await res.json()


async def test_route_and_message_identity(client):
    req = await request_invoice(client)
    raw = email()
    assert (await submit(client, raw))["state"] == "held"
    await call(client, SERVICES, PARTNER)
    await call(client, SERVICES, PARTNER, 409)
    await call(client, SERVICES, {**PARTNER, "partner_id": "other"}, 409)
    for invalid in (
        email(sender="unknown@example.test"),
        email("PO1"),
        email("[PO: PO2]"),
        email(copies=2),
        email("[PO: PO1] [PO: PO2]"),
        b"bad message",
    ):
        assert (await submit(client, invalid))["state"] == "held"
    result = await submit(client, raw)
    assert result["state"] == "imported"
    doc = await call(client, "/documents/" + result["document_id"])
    assert doc["filename"] == "invoice.json" and doc["request_id"] == req["id"]
    assert doc["validation"]["gst"]["state"] == "format_only"
    from durable_engine_client import Client

    sdk = Client(str(client.make_url("/")))
    assert (await asyncio.to_thread(sdk.import_email, raw))["state"] == "duplicate"
    assert (await asyncio.to_thread(sdk.partner_services))["partners"][0]["partner_id"] == "acme"
    assert len((await call(client, "/documents"))["documents"]) == 1
    await call(client, path(doc) + "/review", decision(doc, "reject"))
    assert (await call(client, SERVICES))["outgoing"][0]["decision"] == "rejected"
    await call(client, SERVICES, {**PARTNER, "version": 1, "email": "other@example.test"})
    assert (await call(client, SERVICES))["outgoing"][0]["state"] == "cancelled"


async def test_gst_enforcement_and_refresh(client, monkeypatch):
    assert partner_services.valid_gstin(GST)
    assert not partner_services.valid_gstin(GST[:-1] + "A")
    req = await request_invoice(client)
    await call(client, "/goods-receipts", receipt())
    await call(client, SERVICES, {**PARTNER, "gstin": "invalid"}, 400)
    await call(client, SERVICES, {**PARTNER, "gstin": GST})
    doc = await upload(client, req, supplier_gstin=GST)
    assert doc["validation"]["gst"]["state"] == "unconfigured"
    await call(client, path(doc) + "/review", decision(doc), 400)
    seen = []
    status = "Suspended"

    def lookup(request):
        seen.append(request)
        assert request.url.host == "api.clear.in"
        assert request.headers["X-Cleartax-Auth-Token"] == "test-token"
        assert request.url.params["gstin"] == GST
        if status == "offline":
            raise httpx.ConnectTimeout("offline")
        return httpx.Response(200, json={"gstin": GST, "lgnm": "Training Supplier", "sts": status})

    original = httpx.Client
    monkeypatch.setattr(
        httpx, "Client", lambda **kw: original(transport=httpx.MockTransport(lookup), **kw)
    )
    monkeypatch.setenv("DURABLE_GST_TOKEN", "test-token")
    monkeypatch.setenv("DURABLE_GST_ENTITY", "test-entity")
    for state, expected in (
        ("Suspended", "inactive"),
        ("offline", "unavailable"),
        ("Active", "verified"),
    ):
        status = state
        result = await call(client, SERVICES + "/gst", {"partner_id": "acme"})
        assert result["state"] == expected
        if state != "Active":
            await call(client, path(doc) + "/review", decision(doc), 400)
    for wrong in ("", "fake", "29ABCDE1234F1ZW"):
        await call(client, path(doc) + "/review", decision(doc, supplier_gstin=wrong), 400)
    verified = await call(client, path(doc) + "/review", decision(doc))
    assert verified["validation"]["gst"]["state"] == "verified"
    assert len(seen) == 3


async def test_uncertain_delivery_requires_explicit_retry(client, monkeypatch):
    req = await request_invoice(client)
    await call(client, SERVICES, PARTNER)
    doc = await upload(client, req)
    await call(client, path(doc) + "/review", decision(doc, "reject"))
    journal = client.app[JOURNAL_KEY]
    monkeypatch.setattr(mail_worker, "deliver", lambda _: ("uncertain", "connection closed"))
    assert mail_worker.send_one(journal)
    assert not mail_worker.send_one(journal)
    job = (await call(client, SERVICES))["outgoing"][0]
    route = SERVICES + "/mail/" + job["id"] + "/retry"
    await call(client, route, {}, 409)
    await call(client, route, {"accept_duplicate": True})
    assert (await call(client, SERVICES))["outgoing"][0]["state"] == "queued"


def localhost_tls(tmp_path, monkeypatch):
    key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    name = x509.Name([x509.NameAttribute(x509.NameOID.COMMON_NAME, "Local mailbox")])
    now = datetime.now(UTC)
    cert = (
        x509.CertificateBuilder()
        .subject_name(name)
        .issuer_name(name)
        .public_key(key.public_key())
        .serial_number(20)
        .not_valid_before(now - timedelta(hours=1))
        .not_valid_after(now + timedelta(hours=1))
        .add_extension(
            x509.SubjectAlternativeName([x509.IPAddress(ip_address("127.0.0.1"))]), False
        )
        .sign(key, hashes.SHA256())
    )
    pem = tmp_path / "cert.pem"
    pem.write_bytes(cert.public_bytes(serialization.Encoding.PEM))
    private = tmp_path / "key.pem"
    private.write_bytes(
        key.private_bytes(
            serialization.Encoding.PEM,
            serialization.PrivateFormat.PKCS8,
            serialization.NoEncryption(),
        )
    )
    ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    ctx.load_cert_chain(pem, private)
    monkeypatch.setenv("SSL_CERT_FILE", str(pem))
    return ctx


async def test_real_tls_imap_and_smtp(client, monkeypatch, tmp_path):
    raw = email()
    delivered = []
    commands = []

    async def imap(reader, writer):
        writer.write(b"* OK IMAP4rev1 ready\r\n")
        while line := await reader.readline():
            tag, command, *args = line.split()
            commands.append(command)
            if command == b"LOGOUT":
                writer.write(b"* BYE logging out\r\n")
                break
            if command == b"CAPABILITY":
                writer.write(b"* CAPABILITY IMAP4rev1\r\n")
            if command == b"EXAMINE":
                writer.write(b"* 1 EXISTS\r\n* OK [UIDVALIDITY 42] stable\r\n")
            if command == b"UID" and args[0] == b"SEARCH":
                writer.write(b"* SEARCH 7\r\n")
            if command == b"UID" and args[0] == b"FETCH":
                commands.append(b"FETCH")
                writer.write(b"* 1 FETCH (UID 7 BODY[]<0> {%d}\r\n" % len(raw) + raw + b")\r\n")
            writer.write(tag + b" OK done\r\n")
        writer.close()

    async def smtp(reader, writer):
        writer.write(b"220 localhost\r\n")
        while line := await reader.readline():
            if line.lower().startswith(b"ehlo"):
                writer.write(b"250-localhost\r\n250 AUTH PLAIN\r\n")
            elif line.lower().startswith(b"auth"):
                writer.write(b"235 OK\r\n")
            elif line.lower().startswith(b"data"):
                writer.write(b"354 Send\r\n")
                delivered.append(await reader.readuntil(b"\r\n.\r\n"))
                writer.write(b"250 OK\r\n")
            else:
                writer.write(b"250 OK\r\n")
        writer.close()

    ctx = localhost_tls(tmp_path, monkeypatch)
    await request_invoice(client)
    await call(client, SERVICES, PARTNER)
    await call(client, "/goods-receipts", receipt())
    async with (
        await asyncio.start_server(imap, "127.0.0.1", 0, ssl=ctx) as inbox,
        await asyncio.start_server(smtp, "127.0.0.1", 0, ssl=ctx) as outbox,
    ):
        for key, server in (("IMAP", inbox), ("SMTP", outbox)):
            for var, value in (
                ("HOST", "127.0.0.1"),
                ("PORT", str(server.sockets[0].getsockname()[1])),
                ("USER", "local"),
                ("PASSWORD", "sample"),
            ):
                monkeypatch.setenv(f"DURABLE_{key}_{var}", value)
        monkeypatch.setenv("DURABLE_SMTP_SECURITY", "tls")
        monkeypatch.setenv("DURABLE_SMTP_FROM", "test@example.test")
        async with asyncio.timeout(10):
            while True:
                docs = (await call(client, "/documents"))["documents"]
                if docs:
                    break
                await asyncio.sleep(0.1)
        doc = docs[0]
        assert doc["actor"] == "email:imap"
        assert (await call(client, SERVICES + "/check", {}))["imported"] == 0
        assert commands.count(b"FETCH") == 1 and b"EXAMINE" in commands
        await call(client, path(doc) + "/review", decision(doc))
        async with asyncio.timeout(10):
            while True:
                if (await call(client, SERVICES))["outgoing"][0]["state"] == "sent":
                    break
                await asyncio.sleep(0.1)
        assert len(delivered) == 1
        reply = BytesParser(policy=policy.default).parsebytes(delivered[0])
        assert reply["To"] == PARTNER["email"]
        assert "approved" in reply["Subject"]
        assert "Verified quantities" not in reply.get_content()
        assert "sample" not in json.dumps(await call(client, SERVICES))
