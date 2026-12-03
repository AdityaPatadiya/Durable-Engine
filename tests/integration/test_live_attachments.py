"""Opt-in live protocol tests. Use only isolated brokers, never existing project topics.

DURABLE_TEST_KAFKA=127.0.0.1:19094 DURABLE_TEST_REDIS=127.0.0.1:16394 pytest ...
"""

from __future__ import annotations

import asyncio
import json
import logging
import os
import sys
import uuid
from pathlib import Path

import httpx
import pytest
from aiohttp import web
from aiohttp.test_utils import TestClient, TestServer

from durable_engine.dashboard.server import create_app
from durable_engine.durable.api import JOURNAL_KEY
from durable_engine.durable.bridges import bridge_intellifim
from durable_engine.durable.models import Destination, Event, Pipeline
from durable_engine.durable.store import Journal
from durable_engine.durable.worker import Worker


@pytest.mark.skipif(
    not os.environ.get("DURABLE_TEST_KAFKA"), reason="Set an isolated DURABLE_TEST_KAFKA broker"
)
async def test_live_intellifim_bridge_deduplicates_and_commits_processed_offsets(tmp_path):
    from aiokafka import AIOKafkaConsumer, AIOKafkaProducer, TopicPartition
    from aiokafka.admin import AIOKafkaAdminClient, NewTopic

    bootstrap = os.environ["DURABLE_TEST_KAFKA"]
    admin = AIOKafkaAdminClient(bootstrap_servers=bootstrap)
    await admin.start()
    try:
        if "events.normalized" not in await admin.list_topics():
            await admin.create_topics(
                [NewTopic("events.normalized", num_partitions=2, replication_factor=1)]
            )
    finally:
        await admin.close()
    producer = AIOKafkaProducer(bootstrap_servers=bootstrap)
    await producer.start()
    payloads = [
        {
            "event_id": str(uuid.uuid4()),
            "event_type": "file.modified",
            "source": "wazuh.fim",
            "timestamp": "2026-12-02T01:02:03Z",
            "ingest_timestamp": "2026-12-02T01:02:04Z",
            "host_id": "integration-host-" + str(i),
            "file_path": "/tmp/integration.txt",
            "raw": {},
        }
        for i in range(2)
    ]
    try:
        records = []
        for partition, payload in [(0, payloads[0]), (1, payloads[1]), (0, payloads[0])]:
            records.append(
                await producer.send_and_wait(
                    "events.normalized", json.dumps(payload).encode(), partition=partition
                )
            )
    finally:
        await producer.stop()
    group = "durable-live-" + uuid.uuid4().hex
    async with TestClient(TestServer(create_app(tmp_path))) as client:
        journal = client.app[JOURNAL_KEY]
        journal.put_pipeline(
            Pipeline(
                id="intellifim", name="Live IntelliFIM", destinations=[Destination(name="archive")]
            )
        )
        accepted = await asyncio.wait_for(
            bridge_intellifim(
                bootstrap,
                str(client.make_url("/")),
                "intellifim",
                group,
                ["events.normalized"],
                limit=3,
                validate_schema=True,
            ),
            20,
        )
        assert accepted == 3
        assert journal.summary()["events"] == 2
        inspector = AIOKafkaConsumer(
            bootstrap_servers=bootstrap, group_id=group, enable_auto_commit=False
        )
        await inspector.start()
        try:
            for partition in (0, 1):
                expected = (
                    max(record.offset for record in records if record.partition == partition) + 1
                )
                assert (
                    await inspector.committed(TopicPartition("events.normalized", partition))
                    == expected
                )
        finally:
            await inspector.stop()


@pytest.mark.skipif(
    not os.environ.get("DURABLE_TEST_KAFKA"), reason="Set an isolated DURABLE_TEST_KAFKA broker"
)
async def test_live_bridge_does_not_commit_when_engine_rejects():
    from aiokafka import AIOKafkaConsumer, TopicPartition

    bootstrap = os.environ["DURABLE_TEST_KAFKA"]
    group = "durable-rejected-" + uuid.uuid4().hex
    app = web.Application()

    async def reject(request):
        return web.json_response({"error": "backlog full"}, status=503)

    app.router.add_post("/v1/pipelines/intellifim/events", reject)
    async with TestServer(app) as server:
        with pytest.raises(httpx.HTTPStatusError):
            await asyncio.wait_for(
                bridge_intellifim(
                    bootstrap,
                    str(server.make_url("/")),
                    "intellifim",
                    group,
                    ["events.normalized"],
                    limit=1,
                ),
                15,
            )
    inspector = AIOKafkaConsumer(
        bootstrap_servers=bootstrap, group_id=group, enable_auto_commit=False
    )
    await inspector.start()
    try:
        assert await inspector.committed(TopicPartition("events.normalized", 0)) is None
        assert await inspector.committed(TopicPartition("events.normalized", 1)) is None
    finally:
        await inspector.stop()


@pytest.mark.skipif(
    not os.environ.get("DURABLE_TEST_KAFKA"), reason="Set an isolated DURABLE_TEST_KAFKA broker"
)
async def test_live_kafka_destination_delivers_original_canonical_payload(tmp_path):
    from aiokafka import AIOKafkaConsumer

    bootstrap = os.environ["DURABLE_TEST_KAFKA"]
    topic = "durable-output-" + uuid.uuid4().hex
    journal = Journal(tmp_path)
    journal.put_pipeline(
        Pipeline(
            id="test",
            name="Kafka output",
            destinations=[
                Destination(
                    name="kafka",
                    kind="kafka",
                    endpoint=bootstrap,
                    topic=topic,
                    format="raw",
                )
            ],
        )
    )
    payload = {"event_id": str(uuid.uuid4()), "host_id": "host-42"}
    journal.accept(
        "test",
        Event(
            id=payload["event_id"],
            source="urn:test",
            type="security.event",
            subject="host-42",
            data=payload,
        ),
    )
    consumer = AIOKafkaConsumer(
        topic, bootstrap_servers=bootstrap, auto_offset_reset="earliest", enable_auto_commit=False
    )
    await consumer.start()
    try:
        result = await Worker(journal).drain(15)
        assert result["deliveries"] == {"succeeded": 1}
        message = await asyncio.wait_for(consumer.getone(), 10)
        assert json.loads(message.value) == payload
        assert message.key == b"host-42"
        assert dict(message.headers)["delivery_id"].decode() == journal.deliveries()[0]["id"]
    finally:
        await consumer.stop()
        journal.close()


async def test_live_grpc_destination_exchanges_real_protobuf_bytes(tmp_path):
    import grpc

    received = []

    async def receive(data, context):
        received.append(data)
        return b"ack"

    server = grpc.aio.server()
    server.add_generic_rpc_handlers(
        (
            grpc.method_handlers_generic_handler(
                "durable_engine.RecordService",
                {
                    "SendRecord": grpc.unary_unary_rpc_method_handler(
                        receive,
                        request_deserializer=lambda value: value,
                        response_serializer=lambda value: value,
                    ),
                },
            ),
        )
    )
    port = server.add_insecure_port("127.0.0.1:0")
    await server.start()
    journal = Journal(tmp_path)
    try:
        journal.put_pipeline(
            Pipeline(
                id="test",
                name="gRPC",
                destinations=[
                    Destination(
                        name="grpc",
                        kind="grpc",
                        endpoint=f"127.0.0.1:{port}",
                        format="protobuf",
                    )
                ],
            )
        )
        journal.accept(
            "test", Event(id="grpc-one", source="urn:test", type="test.rpc", data={"value": 42})
        )
        assert (await Worker(journal).drain())["deliveries"] == {"succeeded": 1}
        assert len(received) == 1 and b"grpc-one" in received[0]
    finally:
        journal.close()
        await server.stop(0)


@pytest.mark.skipif(
    not os.environ.get("DURABLE_TEST_REDIS"), reason="Set an isolated DURABLE_TEST_REDIS instance"
)
async def test_real_provenanceguard_alert_keeps_redis_and_durable_outbox(tmp_path, monkeypatch):
    import redis

    pg = (await asyncio.to_thread(Path(__file__).resolve)).parents[3] / "ProvenanceGuard"
    if not (pg / "durable_attachment.py").exists():
        pytest.skip("Sibling ProvenanceGuard repository is unavailable")
    sys.path.insert(0, str(pg))
    import durable_attachment
    from mas.agents.simple_agent import SimpleProductAgent

    host, port = os.environ["DURABLE_TEST_REDIS"].rsplit(":", 1)
    redis_client = redis.Redis(host=host, port=int(port))
    pubsub = redis_client.pubsub()
    pubsub.subscribe("alerts")
    await asyncio.to_thread(pubsub.get_message, timeout=2)

    class StateTracker:
        def update_pallet(self, *args, **kwargs):
            return None

    # Exercise the real producer method without starting blockchain or agent loops.
    agent = SimpleProductAgent.__new__(SimpleProductAgent)
    agent.state_tracker = StateTracker()
    agent.redis_client = redis_client
    agent.logger = logging.getLogger("durable-provenance-test")
    async with TestClient(TestServer(create_app(tmp_path / "server"))) as server:
        journal = server.app[JOURNAL_KEY]
        journal.put_pipeline(
            Pipeline(
                id="provenanceguard", name="PG live", destinations=[Destination(name="archive")]
            )
        )
        monkeypatch.setenv("DURABLE_ENGINE_URL", str(server.make_url("/")))
        monkeypatch.setenv("DURABLE_ENGINE_OUTBOX", str(tmp_path / "pg.sqlite3"))
        try:
            agent.send_alert(
                "temperature_breach",
                {
                    "pallet_id": "PALLET_TEST",
                    "temperature": 11.5,
                    "location": {"lat": 52.5, "lon": 13.4},
                },
            )
            message = await asyncio.to_thread(pubsub.get_message, timeout=3)
            assert message and json.loads(message["data"])["pallet_id"] == "PALLET_TEST"
            assert await asyncio.to_thread(durable_attachment._client.flush, 5)
            assert journal.summary()["events"] == 1
            assert journal.deliveries()[0]["subject"] == "PALLET_TEST"
        finally:
            await asyncio.to_thread(durable_attachment._close)
            pubsub.close()
            redis_client.close()
            sys.path.remove(str(pg))
