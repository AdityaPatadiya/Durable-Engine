"""Correctness tests exercise boundaries, not just the happy-path implementation."""

from __future__ import annotations

import asyncio
import hashlib
import hmac
import sqlite3
import sys
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import pytest
from aiohttp import web
from aiohttp.test_utils import TestClient, TestServer

from durable_engine.dashboard.server import create_app
from durable_engine.durable.api import JOURNAL_KEY
from durable_engine.durable.bridges import ingest_file, intellifim_event
from durable_engine.durable.lab import run_lab
from durable_engine.durable.models import Destination, Event, Pipeline, digest
from durable_engine.durable.store import CapacityError, ConflictError, Journal
from durable_engine.durable.worker import Worker


def event(identifier="one", subject="entity-a", **data):
    return Event(
        id=identifier,
        source="urn:test",
        type="order.created",
        subject=subject,
        data=data or {"value": 42},
    )


@pytest.fixture
def journal(tmp_path):
    value = Journal(tmp_path / "journal")
    value.put_pipeline(
        Pipeline(
            id="test",
            name="Test",
            destinations=[Destination(name="archive", rate_per_second=10000)],
        )
    )
    yield value
    value.close()


async def wait_for(predicate, deadline_seconds=8):
    async with asyncio.timeout(deadline_seconds):
        while True:
            result = predicate()
            if result:
                return result
            await asyncio.sleep(0.02)


def test_atomic_acceptance_dedup_and_identity_conflict(journal):
    first = journal.accept("test", event())
    duplicate = journal.accept("test", event())
    assert not first["duplicate"] and duplicate["duplicate"]
    assert first["deliveries"] == duplicate["deliveries"]
    with pytest.raises(ConflictError):
        journal.accept("test", event(value=43))
    assert journal.summary()["events"] == 1
    assert journal.verify()["ok"]


def test_bad_mapping_rolls_back_all_destinations_and_checkpoint(journal):
    journal.put_pipeline(
        Pipeline(
            id="test",
            name="Test",
            destinations=[
                Destination(name="valid"),
                Destination(name="invalid", required_fields=["missing.value"]),
            ],
        )
    )
    with pytest.raises(ValueError, match="Missing input field"):
        journal.accept("test", event(), checkpoint=("file-one", 7))
    assert journal.file_offset("file-one") == 0
    assert journal.summary()["events"] == 0
    assert not journal.deliveries()


def test_revision_change_keeps_frozen_bytes_and_old_configuration(journal):
    before = journal.accept("test", event())
    original = journal.delivery(before["deliveries"][0]["id"])
    journal.put_pipeline(
        Pipeline(
            id="test", name="Changed", destinations=[Destination(name="archive", format="raw")]
        )
    )
    assert journal.delivery(original["id"])["payload_hash"] == original["payload_hash"]
    assert journal.delivery(original["id"])["config"]["format"] == "cloudevents"
    newer = journal.accept("test", event("two"))
    assert journal.delivery(newer["deliveries"][0]["id"])["payload_preview"] == '{"value":42}'
    assert journal.accept("test", event())["duplicate"]


def test_acceptance_capacity_is_atomic_and_duplicate_remains_available(tmp_path):
    journal = Journal(tmp_path, max_pending=1)
    try:
        journal.put_pipeline(Pipeline(id="test", name="Test", destinations=[Destination(name="a")]))
        journal.accept("test", event())
        assert journal.accept("test", event())["duplicate"]
        with pytest.raises(CapacityError):
            journal.accept("test", event("two"))
        assert journal.summary()["events"] == 1
    finally:
        journal.close()


def test_separate_connections_concurrently_accept_same_event_once(journal):
    def submit(_):
        other = Journal(journal.directory)
        try:
            return other.accept("test", event())
        finally:
            other.close()

    with ThreadPoolExecutor(max_workers=8) as pool:
        results = list(pool.map(submit, range(24)))
    assert sum(not r["duplicate"] for r in results) == 1
    assert journal.summary()["events"] == 1
    assert len(journal.deliveries()) == 1


def test_rate_and_concurrency_gates_are_shared_across_workers(journal):
    journal.put_pipeline(
        Pipeline(
            id="test",
            name="Rate",
            destinations=[Destination(name="archive", rate_per_second=2, concurrency=1)],
        )
    )
    journal.accept("test", event())
    journal.accept("test", event("two"))
    start = time.time()
    first = journal.claim("worker-a", now=start)
    assert first
    assert journal.claim("worker-b", now=start + 0.01) is None
    journal.mark_sending(first)
    journal.finish(first, "succeeded")
    assert journal.claim("worker-b", now=start + 0.49) is None
    assert journal.claim("worker-b", now=start + 0.51)


@pytest.mark.parametrize(
    "sending,kind,expected",
    [(False, "http", "retry"), (True, "http", "uncertain"), (True, "sqlite", "retry")],
)
def test_expired_lease_recovery_and_fencing(journal, sending, kind, expected):
    journal.put_pipeline(
        Pipeline(
            id="test",
            name="Leases",
            destinations=[
                Destination(
                    name="archive",
                    kind=kind,
                    endpoint="http://127.0.0.1:1" if kind == "http" else "",
                    rate_per_second=10000,
                )
            ],
        )
    )
    accepted = journal.accept("test", event())
    first = journal.claim("dead-worker")
    if sending:
        journal.mark_sending(first)
    with journal.transaction() as db:
        db.execute("UPDATE deliveries SET lease_until=?", (time.time() - 1,))
    second = journal.claim("replacement")
    actual = journal.delivery(accepted["deliveries"][0]["id"])
    if expected == "uncertain":
        assert second is None and actual["state"] == "uncertain"
    else:
        assert second and second["attempts"] == 2
    assert journal.finish(first, "succeeded") is False
    assert journal.delivery(actual["id"])["state"] != "succeeded"


async def test_independent_destinations_real_storage_and_retries(journal):
    journal.put_pipeline(
        Pipeline(
            id="test",
            name="Fanout",
            destinations=[
                Destination(name="archive", rate_per_second=10000),
                Destination(
                    name="retry",
                    kind="mock",
                    fail_first=2,
                    retry_base_seconds=0.01,
                    rate_per_second=10000,
                ),
            ],
        )
    )
    for number in range(12):
        journal.accept("test", event(str(number)))
    result = await Worker(journal, concurrency=8).drain()
    assert result["deliveries"] == {"succeeded": 24}
    assert all(
        row["attempts"] == (3 if row["destination"] == "retry" else 1)
        for row in journal.deliveries()
    )
    with sqlite3.connect(journal.directory / "receiver.sqlite3") as db:
        assert db.execute("SELECT COUNT(*) FROM received").fetchone()[0] == 12
    assert journal.verify()["ok"]


async def test_two_real_worker_processes_do_not_duplicate_receiver_effects(journal):
    for number in range(40):
        journal.accept("test", event(str(number)))
    processes = [
        await asyncio.create_subprocess_exec(
            sys.executable,
            "-m",
            "durable_engine",
            "worker",
            "--data-dir",
            str(journal.directory),
            "--drain",
            "--timeout",
            "20",
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
        )
        for _ in range(2)
    ]
    results = await asyncio.gather(*(asyncio.wait_for(p.communicate(), 25) for p in processes))
    assert all(p.returncode == 0 for p in processes), results
    assert journal.summary()["deliveries"] == {"succeeded": 40}
    assert all(row["attempts"] == 1 for row in journal.deliveries())
    with sqlite3.connect(journal.directory / "receiver.sqlite3") as db:
        assert db.execute("SELECT COUNT(*) FROM received").fetchone()[0] == 40


async def test_entity_ordering_blocks_failed_entity_but_other_entities_continue(journal):
    broken = True
    calls = []

    async def handler(request):
        data = await request.json()
        calls.append(data["id"])
        return web.Response(status=400 if broken and data["id"] == "one" else 200)

    app = web.Application()
    app.router.add_post("/receive", handler)
    async with TestServer(app) as server:
        journal.put_pipeline(
            Pipeline(
                id="test",
                name="Ordered",
                destinations=[
                    Destination(
                        name="receiver",
                        kind="http",
                        endpoint=str(server.make_url("/receive")),
                        ordered=True,
                        rate_per_second=10000,
                        max_attempts=1,
                    )
                ],
            )
        )
        first = journal.accept("test", event("one", "entity-a"))["deliveries"][0]["id"]
        second = journal.accept("test", event("two", "entity-a"))["deliveries"][0]["id"]
        other = journal.accept("test", event("three", "entity-b"))["deliveries"][0]["id"]
        worker = Worker(journal)
        task = asyncio.create_task(worker.run())
        try:
            await wait_for(lambda: journal.delivery(other)["state"] == "succeeded")
            assert journal.delivery(first)["state"] == "failed"
            assert journal.delivery(second)["attempts"] == 0
        finally:
            worker.stop()
            await task
        original_hash = journal.delivery(first)["payload_hash"]
        broken = False
        journal.replay(first, "Fixed receiver validation")
        await Worker(journal).drain()
        assert journal.delivery(second)["state"] == "succeeded"
        assert journal.delivery(first)["payload_hash"] == original_hash
        assert len(journal.delivery(first)["history"]) == 2
        assert calls.index("two") > max(i for i, value in enumerate(calls) if value == "one")


def test_uncertain_requires_explicit_replay_and_success_cannot_be_replayed(journal):
    acceptance = journal.accept("test", event())
    delivery = journal.claim("worker")
    journal.mark_sending(delivery)
    journal.finish(delivery, "uncertain", "lost acknowledgement")
    delivery_id = acceptance["deliveries"][0]["id"]
    with pytest.raises(ConflictError, match="uncertain"):
        journal.replay(delivery_id, "try again")
    with pytest.raises(ValueError, match="reason"):
        journal.replay(delivery_id, "", force=True)
    journal.replay(delivery_id, "Checked receiver and accept duplicate risk", force=True)
    delivery = journal.claim("worker", now=time.time() + 1)
    journal.finish(delivery, "succeeded")
    with pytest.raises(ConflictError):
        journal.replay(delivery_id, "Should be rejected")


def test_import_resumes_only_after_atomic_acceptance_and_uses_content_identity(journal, tmp_path):
    source = tmp_path / "events.jsonl"
    source.write_text('{"id":"a"}\n{"id":"b"}\n')
    first = ingest_file(journal, "test", source)
    second = ingest_file(journal, "test", source)
    assert first["accepted"] == 2
    assert second["accepted"] == 0 and second["resumed_past"] == 2
    source.write_text('{"id":"new-a"}\n')
    third = ingest_file(journal, "test", source)
    assert third["fingerprint"] != first["fingerprint"] and third["accepted"] == 1
    assert journal.summary()["events"] == 3


@pytest.mark.parametrize(
    "format_name", ["cloudevents", "raw", "json", "protobuf", "xml", "avro", "cql_map"]
)
async def test_all_formats_are_frozen_and_delivered(journal, format_name):
    journal.put_pipeline(
        Pipeline(
            id="test",
            name="Formats",
            destinations=[Destination(name="archive", format=format_name)],
        )
    )
    journal.accept("test", event())
    assert (await Worker(journal).drain())["deliveries"] == {"succeeded": 1}
    assert journal.verify()["ok"]


async def test_full_failure_lab_uses_real_crash_and_network_loss(tmp_path):
    report = await run_lab(tmp_path)
    assert report["ok"], report
    assert len(report["checks"]) == 5
    assert report["checks"][0]["evidence"]["child_exit"] == 86
    assert (Path(report["directory"]) / "report.json").is_file()


def test_audit_and_event_tampering_are_detected(journal):
    journal.accept("test", event())
    with journal.transaction() as db:
        db.execute("UPDATE events SET body='{}'")
        db.execute("UPDATE audit SET details='{}' WHERE action='pipeline.revised'")
    result = journal.verify()
    assert not result["ok"]
    assert any("Event hash" in error for error in result["errors"])
    assert any("Audit chain" in error for error in result["errors"])


async def test_api_acceptance_conflicts_validation_and_restart(tmp_path):
    async with TestClient(TestServer(create_app(tmp_path))) as client:
        body = event().model_dump(mode="json", exclude_none=True)
        response = await client.post("/v1/pipelines/local-demo/events", json=body)
        assert response.status == 202
        accepted = await response.json()
        assert accepted["durable"]
        assert (await client.post("/v1/pipelines/local-demo/events", json=body)).status == 200
        assert (await client.post("/v1/pipelines/absent/events", json=body)).status == 404
        body["data"]["value"] = 99
        assert (await client.post("/v1/pipelines/local-demo/events", json=body)).status == 409
        assert (
            await client.post("/v1/pipelines/local-demo/events", json={"data": {}})
        ).status == 400
        assert (
            await client.post("/v1/lab", json={}, headers={"Origin": "https://attacker.invalid"})
        ).status == 403
        for path in ("/v1/openapi.json", "/v1/capabilities", "/v1/metrics", "/v1/verify"):
            assert (await client.get(path)).status == 200
        await wait_for(
            lambda: client.app[JOURNAL_KEY].summary()["deliveries"].get("succeeded") == 2
        )
    async with TestClient(TestServer(create_app(tmp_path))) as client:
        result = await (await client.get("/v1/status")).json()
        assert result["events"] == 1 and result["deliveries"] == {"succeeded": 2}
        detail = await (
            await client.get("/v1/deliveries/" + accepted["deliveries"][0]["id"])
        ).json()
        assert detail["history"] and detail["event"]["id"] == "one"


async def test_api_authentication_signature_and_capacity(tmp_path, monkeypatch):
    monkeypatch.setenv("DURABLE_ENGINE_TOKEN", "test-local-token")
    monkeypatch.setenv("DURABLE_ENGINE_INGRESS_SECRET", "test-local-secret")
    app = create_app(tmp_path, durable_worker=False)
    app[JOURNAL_KEY].max_pending = 1
    async with TestClient(TestServer(app)) as client:
        assert (await client.get("/api/status")).status == 401
        assert (await client.get("/v1/status")).status == 401
        assert (await client.get("/v1/health")).status == 503
        headers = {"Authorization": "Bearer test-local-token", "Content-Type": "application/json"}
        assert (await client.get("/v1/status", headers=headers)).status == 200
        body = event().model_dump_json().encode()
        url = "/v1/pipelines/local-demo/events"
        assert (await client.post(url, data=body, headers=headers)).status == 401
        timestamp = str(int(time.time()))
        headers["X-Engine-Timestamp"] = timestamp
        headers["X-Engine-Signature"] = hmac.new(
            b"test-local-secret", timestamp.encode() + b"." + body, hashlib.sha256
        ).hexdigest()
        assert (await client.post(url, data=body, headers=headers)).status == 503
        assert app[JOURNAL_KEY].summary()["events"] == 0


async def test_client_outbox_survives_offline_engine_and_process_reopen(tmp_path):
    from durable_engine_client import Client, DeliveryError, SpoolingClient

    async with TestClient(TestServer(create_app(tmp_path / "server"))) as server:
        url = str(server.make_url("/"))

        class OfflineClient(Client):
            def send_event(self, event):
                raise DeliveryError("engine offline")

        spool_path = tmp_path / "producer.sqlite3"
        spool = SpoolingClient(spool_path, OfflineClient(url), autostart=False)
        spool.publish({"order": 42}, event_id="fixed", source="urn:producer")
        assert spool.pump_once()
        assert spool.status()["counts"] == {"pending": 1}
        spool.close()
        with SpoolingClient(spool_path, Client(url), autostart=False) as restored:
            assert await asyncio.to_thread(restored.flush, 5)
            assert restored.status()["counts"] == {"sent": 1}
        status = await (await server.get("/v1/status")).json()
        assert status["events"] == 1
        with pytest.raises(ValueError, match="different engine"):
            SpoolingClient(spool_path, Client("http://127.0.0.1:1"), autostart=False)


def test_client_outbox_identity_conflict_and_local_capacity(tmp_path):
    from durable_engine_client import Client, DeliveryError, SpoolingClient

    with SpoolingClient(
        tmp_path / "spool.sqlite3", Client(), autostart=False, max_pending=1
    ) as spool:
        assert spool.publish({"v": 1}, event_id="one") == "one"
        assert spool.publish({"v": 1}, event_id="one") == "one"
        with pytest.raises(ValueError, match="different content"):
            spool.publish({"v": 2}, event_id="one")
        with pytest.raises(DeliveryError, match="capacity"):
            spool.publish({"v": 2}, event_id="two")


def test_real_intellifim_canonical_schema_contract():
    pytest.importorskip("intellifim_schemas")
    payload = {
        "event_id": "d44a2089-24dc-40db-ad5d-4ba79d7f056a",
        "event_type": "file.modified",
        "source": "wazuh.fim",
        "timestamp": "2026-12-02T01:02:03Z",
        "ingest_timestamp": "2026-12-02T01:02:04Z",
        "host_id": "test-host",
        "file_path": "/tmp/example.txt",
        "raw": {},
    }
    mapped = intellifim_event("events.normalized", payload, validate_schema=True)
    assert mapped.data == payload
    assert mapped.id == payload["event_id"] and mapped.subject == "test-host"
    with pytest.raises(ValueError):
        intellifim_event(
            "events.normalized", {**payload, "source": "not-real"}, validate_schema=True
        )


async def test_real_provenanceguard_producer_hook_spools_and_forwards(tmp_path, monkeypatch):
    import importlib.util

    pg = (await asyncio.to_thread(Path(__file__).resolve)).parents[3] / "ProvenanceGuard"
    if not (pg / "durable_attachment.py").exists():
        pytest.skip("Sibling ProvenanceGuard repository is not available")
    spec = importlib.util.spec_from_file_location(
        "pg_durable_attachment", pg / "durable_attachment.py"
    )
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    packet = {
        "pallet_id": "PALLET_001",
        "temperature": 9.5,
        "location": {"lat": 52.5, "lon": 13.4},
        "timestamp": "2026-12-02T01:02:03Z",
    }
    assert module.publish(packet, "sensor.updated") is None
    async with TestClient(TestServer(create_app(tmp_path / "server"))) as server:
        journal = server.app[JOURNAL_KEY]
        journal.put_pipeline(
            Pipeline(id="provenanceguard", name="PG", destinations=[Destination(name="archive")])
        )
        monkeypatch.setenv("DURABLE_ENGINE_URL", str(server.make_url("/")))
        monkeypatch.setenv("DURABLE_ENGINE_OUTBOX", str(tmp_path / "pg-outbox.sqlite3"))
        try:
            first = module.publish(packet, "sensor.updated")
            assert module.publish(packet, "sensor.updated") == first
            assert await asyncio.to_thread(module._client.flush, 5)
            await wait_for(lambda: journal.summary()["deliveries"].get("succeeded") == 1)
            assert journal.summary()["events"] == 1
            assert journal.deliveries()[0]["subject"] == "PALLET_001"
        finally:
            await asyncio.to_thread(module._close)


def test_sqlite_wal_guard_uses_known_fixed_releases():
    from durable_engine.durable.store import safe_journal_mode

    for version in [(3, 40, 1), (3, 44, 5), (3, 50, 6), (3, 51, 2)]:
        assert safe_journal_mode(version) == "DELETE"
    for version in [(3, 44, 6), (3, 50, 7), (3, 51, 3), (3, 53, 1)]:
        assert safe_journal_mode(version) == "WAL"


def test_tampering_with_both_event_and_its_hash_still_conflicts_with_audit(journal):
    journal.accept("test", event())
    with journal.transaction() as db:
        db.execute("UPDATE events SET body=?,body_hash=?", ("{}", digest("{}")))
    assert not journal.verify()["ok"]


def test_mapping_expansion_and_deep_payload_are_bounded(journal):
    journal.put_pipeline(
        Pipeline(
            id="test",
            name="Bounded mapping",
            destinations=[
                Destination(
                    name="archive",
                    mapping={f"copy_{i}": "large" for i in range(10)},
                )
            ],
        )
    )
    with pytest.raises(ValueError, match="Mapped data"):
        journal.accept("test", event(large="a" * 200_000))
    data = {}
    cursor = data
    for _ in range(35):
        cursor["next"] = {}
        cursor = cursor["next"]
    with pytest.raises(ValueError, match="nesting"):
        event(**data)
    assert journal.summary()["events"] == 0


async def test_api_operator_reconciliation_requires_evidence_and_preserves_assertion(tmp_path):
    async with TestClient(TestServer(create_app(tmp_path, durable_worker=False))) as client:
        journal = client.app[JOURNAL_KEY]
        journal.accept("local-demo", event())
        claimed = journal.claim("test-investigation")
        journal.mark_sending(claimed)
        journal.finish(claimed, "uncertain", "response missing")
        url = "/v1/deliveries/" + claimed["id"] + "/resolve"
        assert (
            await client.post(
                url, json={"decision": "committed", "reason": "checked", "evidence": ""}
            )
        ).status == 400
        response = await client.post(
            url,
            json={
                "decision": "committed",
                "reason": "Verified business operation",
                "evidence": "Receiver transaction ref LOCAL-42",
            },
        )
        assert response.status == 200
        resolved = await response.json()
        assert resolved["state"] == "succeeded"
        assert resolved["receipt"]["level"] == "operator_assertion"
        assert (
            await client.post(
                url, json={"decision": "not_applied", "reason": "checked", "evidence": "ref"}
            )
        ).status == 409
        assert journal.verify()["ok"]


async def test_attachable_order_receiver_receipts_and_stale_versions(tmp_path, monkeypatch):
    import importlib.util

    example = (
        (await asyncio.to_thread(Path(__file__).resolve)).parents[2]
        / "examples"
        / "order_service.py"
    )
    spec = importlib.util.spec_from_file_location("example_order_service", example)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    monkeypatch.setenv("ORDER_SERVICE_TOKEN", "local-order-token")
    monkeypatch.setenv("ORDER_TEST_TOKEN", "local-order-token")
    monkeypatch.setenv("ORDER_SERVICE_SIGNING_SECRET", "local-order-secret")
    monkeypatch.setenv("ORDER_TEST_SECRET", "local-order-secret")
    receiver_path = tmp_path / "orders.sqlite3"
    journal = Journal(tmp_path / "engine")
    async with TestServer(module.create_app(receiver_path, drop_first_response=True)) as receiver:
        base = str(receiver.make_url("/")).rstrip("/")
        journal.put_pipeline(
            Pipeline(
                id="test",
                name="Attached order service",
                destinations=[
                    Destination(
                        name="orders",
                        kind="http",
                        endpoint=base + "/inbox",
                        receipt_url=base + "/receipts/{delivery_id}",
                        idempotency="receipt",
                        token_env="ORDER_TEST_TOKEN",
                        signing_secret_env="ORDER_TEST_SECRET",
                        ordered=True,
                        retry_base_seconds=0.01,
                        rate_per_second=10000,
                    )
                ],
            )
        )
        try:
            for identifier, version, status in [
                ("first", 1, "created"),
                ("second", 2, "fulfilled"),
                ("late-old", 1, "created"),
            ]:
                journal.accept(
                    "test",
                    Event(
                        id=identifier,
                        source="urn:orders-test",
                        type="order.updated",
                        subject="ORD-42",
                        data={"order_id": "ORD-42", "version": version, "status": status},
                    ),
                )
            assert (await Worker(journal).drain())["deliveries"] == {"succeeded": 3}
            assert all(row["attempts"] == 2 for row in journal.deliveries())
            with sqlite3.connect(receiver_path) as db:
                assert db.execute("SELECT version,status FROM orders").fetchall() == [
                    (2, "fulfilled")
                ]
                assert db.execute("SELECT COUNT(*) FROM receipts").fetchone()[0] == 3
            assert journal.deliveries()[-1]["receipt"]["effect"] == "ignored_stale"
        finally:
            journal.close()


def test_existing_rollback_workspace_is_not_promoted_by_newer_runtime(tmp_path):
    path = tmp_path / "journal.sqlite3"
    with sqlite3.connect(path) as db:
        db.execute("CREATE TABLE existing_workspace(value INTEGER)")
    journal = Journal(tmp_path)
    try:
        assert journal.mode == "DELETE"
        assert journal.db.execute("SELECT mode FROM storage_mode").fetchone()[0] == "DELETE"
    finally:
        journal.close()


def test_older_worker_refuses_persisted_wal_choice(tmp_path, monkeypatch):
    journal = Journal(tmp_path)
    journal.close()
    with sqlite3.connect(tmp_path / "journal.sqlite3") as db:
        db.execute("UPDATE storage_mode SET mode='WAL'")
    monkeypatch.setattr("durable_engine.durable.store.safe_journal_mode", lambda: "DELETE")
    with pytest.raises(RuntimeError, match="patched SQLite"):
        Journal(tmp_path)


def test_ambiguity_survives_later_known_failures_and_retry_exhaustion(journal):
    journal.put_pipeline(
        Pipeline(
            id="test",
            name="Ambiguous budget",
            destinations=[
                Destination(
                    name="receiver",
                    kind="http",
                    endpoint="http://127.0.0.1:1",
                    idempotency="key",
                    max_attempts=2,
                    retry_base_seconds=0.01,
                    rate_per_second=10000,
                )
            ],
        )
    )
    accepted = journal.accept("test", event())
    first = journal.claim("first")
    journal.mark_sending(first)
    journal.finish(first, "retry", "Response lost after possible commit", ambiguous=True)
    second = journal.claim("second", now=time.time() + 1)
    journal.mark_sending(second)
    journal.finish(second, "retry", "Connection could not be established")
    result = journal.delivery(accepted["deliveries"][0]["id"])
    assert result["state"] == "uncertain" and result["ambiguous"] == 1
    journal.resolve(
        result["id"], "not_applied", "Checked receiver", "No operation for this delivery ID"
    )
    third = journal.claim("third", now=time.time() + 2)
    journal.finish(third, "failed", "Permanent rejection before effects")
    assert journal.delivery(result["id"])["state"] == "failed"


def test_expired_final_lease_after_send_remains_uncertain(journal):
    journal.put_pipeline(
        Pipeline(
            id="test",
            name="One attempt",
            destinations=[Destination(name="archive", max_attempts=1)],
        )
    )
    accepted = journal.accept("test", event())
    claimed = journal.claim("crashed")
    journal.mark_sending(claimed)
    with journal.transaction() as db:
        db.execute("UPDATE deliveries SET lease_until=?", (time.time() - 1,))
    assert journal.claim("recovery") is None
    assert journal.delivery(accepted["deliveries"][0]["id"])["state"] == "uncertain"


def test_schema_one_migrates_without_changing_payloads(journal):
    accepted = journal.accept("test", event())
    delivery_id = accepted["deliveries"][0]["id"]
    old_hash = journal.delivery(delivery_id)["payload_hash"]
    with journal.transaction() as db:
        db.execute("ALTER TABLE deliveries DROP COLUMN ambiguous")
        db.execute("UPDATE schema_version SET version=1")
    migrated = Journal(journal.directory)
    try:
        assert migrated.db.execute("SELECT version FROM schema_version").fetchone()[0] == 2
        assert migrated.delivery(delivery_id)["payload_hash"] == old_hash
        assert migrated.verify()["ok"]
    finally:
        migrated.close()


async def test_receipt_budget_one_does_not_mislabel_missing_ack_as_failed(journal):
    async def handler(request):
        await request.read()
        return web.Response(text="accepted without a receipt", content_type="text/plain")

    app = web.Application()
    app.router.add_post("/receive", handler)
    async with TestServer(app) as receiver:
        journal.put_pipeline(
            Pipeline(
                id="test",
                name="Receipt budget",
                destinations=[
                    Destination(
                        name="receiver",
                        kind="http",
                        endpoint=str(receiver.make_url("/receive")),
                        idempotency="receipt",
                        receipt_url=str(receiver.make_url("/")) + "receipts/{delivery_id}",
                        max_attempts=1,
                    )
                ],
            )
        )
        accepted = journal.accept("test", event())
        await Worker(journal).drain()
        assert journal.delivery(accepted["deliveries"][0]["id"])["state"] == "uncertain"
