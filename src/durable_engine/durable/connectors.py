"""Live adapters. Success describes the receiver's acknowledgement, not its business result."""

from __future__ import annotations

import asyncio
import hashlib
import hmac
import os
import sqlite3
import time
from dataclasses import dataclass, field
from email.utils import parsedate_to_datetime
from pathlib import Path
from typing import Any, Protocol

import httpx

from durable_engine.durable.models import Destination


@dataclass
class Outcome:
    state: str
    error: str = ""
    receipt: dict[str, Any] = field(default_factory=dict)
    retry_after: float = 0
    ambiguous: bool = False


class Connector(Protocol):
    """Custom adapters may be registered in Worker.connectors by kind."""

    async def send(self, delivery: dict[str, Any], config: Destination) -> Outcome: ...

    async def close(self) -> None: ...


def headers(delivery: dict[str, Any], config: Destination) -> dict[str, str]:
    result = {
        "Content-Type": delivery["content_type"],
        "Idempotency-Key": delivery["id"],
        "X-Delivery-ID": delivery["id"],
        "X-Payload-SHA256": delivery["payload_hash"],
    }
    if config.token_env:
        token = os.environ.get(config.token_env)
        if not token:
            raise ValueError(f"Missing secret environment variable: {config.token_env}")
        result["Authorization"] = "Bearer " + token
    if config.signing_secret_env:
        secret = os.environ.get(config.signing_secret_env)
        if not secret:
            raise ValueError(f"Missing secret environment variable: {config.signing_secret_env}")
        timestamp = str(int(time.time()))
        signed = timestamp.encode() + b"." + bytes(delivery["payload"])
        result["X-Engine-Timestamp"] = timestamp
        result["X-Engine-Signature"] = hmac.new(secret.encode(), signed, hashlib.sha256).hexdigest()
    if delivery.get("traceparent"):
        result["traceparent"] = delivery["traceparent"]
    return result


def receipt_matches(receipt: Any, delivery: dict[str, Any]) -> bool:
    return (
        isinstance(receipt, dict)
        and receipt.get("delivery_id") == delivery["id"]
        and (
            receipt.get("payload_hash") == delivery["payload_hash"]
            and receipt.get("status") == "committed"
        )
    )


class HttpConnector:
    def __init__(self) -> None:
        self.client = httpx.AsyncClient(follow_redirects=False, trust_env=False)

    async def request(self, method: str, url: str, **kwargs: Any) -> httpx.Response:
        # A destination must not be able to exhaust worker memory with its reply.
        async with self.client.stream(method, url, **kwargs) as response:
            body = bytearray()
            async for chunk in response.aiter_bytes():
                if len(body) + len(chunk) > 64 * 1024:
                    raise ValueError("Receiver response exceeds 64 KiB")
                body.extend(chunk)
            return httpx.Response(
                response.status_code,
                headers=response.headers,
                content=bytes(body),
                request=response.request,
            )

    async def send(self, delivery: dict[str, Any], config: Destination) -> Outcome:
        request_headers = headers(delivery, config)
        ambiguous = "retry" if config.safe_to_repeat else "uncertain"
        try:
            # A receipt is authoritative only under the documented atomic receiver contract.
            if config.idempotency == "receipt" and delivery["attempts"] > 1:
                response = await self.request(
                    "GET",
                    config.receipt_url.format(delivery_id=delivery["id"]),
                    headers=request_headers,
                    timeout=config.timeout_seconds,
                )
                if response.status_code == 200:
                    if receipt_matches(response.json(), delivery):
                        return Outcome("succeeded", receipt=response.json())
                    return Outcome("uncertain", "Receipt does not match this delivery and payload")
                if response.status_code != 404:
                    return Outcome(
                        "retry",
                        f"Receipt service returned HTTP {response.status_code}",
                        ambiguous=True,
                    )
            response = await self.request(
                "POST",
                config.endpoint,
                content=delivery["payload"],
                headers=request_headers,
                timeout=config.timeout_seconds,
            )
            if 200 <= response.status_code < 300:
                if config.idempotency == "receipt":
                    try:
                        receipt = response.json()
                    except ValueError:
                        return Outcome(
                            "retry", "Receiver acknowledged without a valid receipt", ambiguous=True
                        )
                    if not receipt_matches(receipt, delivery):
                        return Outcome(
                            "uncertain", "Receiver receipt identity or payload hash mismatch"
                        )
                    return Outcome("succeeded", receipt=receipt)
                return Outcome(
                    "succeeded",
                    receipt={"http_status": response.status_code, "level": "acknowledged"},
                )
            if response.status_code == 429:
                raw = response.headers.get("Retry-After", "1")
                try:
                    delay = float(raw)
                except ValueError:
                    try:
                        delay = parsedate_to_datetime(raw).timestamp() - time.time()
                    except (ValueError, TypeError, OverflowError):
                        delay = 1
                return Outcome(
                    "retry",
                    "Receiver rate limit (HTTP 429)",
                    retry_after=max(0.1, min(delay, 3600)),
                )
            if response.status_code >= 500 or response.status_code == 408:
                return Outcome(
                    ambiguous,
                    f"HTTP {response.status_code}; receiver may have applied the operation",
                    ambiguous=True,
                )
            return Outcome("failed", f"Receiver rejected request: HTTP {response.status_code}")
        except (httpx.ConnectError, httpx.ConnectTimeout, httpx.PoolTimeout):
            return Outcome("retry", "Connection could not be established")
        except (httpx.HTTPError, ValueError) as exc:
            return Outcome(
                ambiguous, f"Response unavailable or invalid: {type(exc).__name__}", ambiguous=True
            )

    async def close(self) -> None:
        await self.client.aclose()


class SqliteConnector:
    """A real local receiver: effect and receipt share the same transaction."""

    def __init__(self, directory: Path):
        self.path = directory / "receiver.sqlite3"

    def _send(self, delivery: dict[str, Any], config: Destination) -> Outcome:
        with sqlite3.connect(self.path, timeout=15) as db:
            db.execute("PRAGMA synchronous=FULL")
            db.execute(
                "CREATE TABLE IF NOT EXISTS received(delivery_id TEXT PRIMARY KEY, payload_hash"
                " TEXT NOT NULL, "
                "pipeline TEXT NOT NULL, destination TEXT NOT NULL, payload BLOB NOT NULL, "
                "committed REAL NOT NULL)"
            )
            db.execute(
                "INSERT OR IGNORE INTO received VALUES(?,?,?,?,?,?)",
                (
                    delivery["id"],
                    delivery["payload_hash"],
                    delivery["pipeline"],
                    config.name,
                    delivery["payload"],
                    time.time(),
                ),
            )
            existing = db.execute(
                "SELECT payload_hash FROM received WHERE delivery_id=?", (delivery["id"],)
            ).fetchone()
            if existing[0] != delivery["payload_hash"]:
                return Outcome(
                    "uncertain", "Receiver already has different bytes for this delivery ID"
                )
        return Outcome(
            "succeeded",
            receipt={
                "delivery_id": delivery["id"],
                "payload_hash": delivery["payload_hash"],
                "status": "committed",
            },
        )

    async def send(self, delivery: dict[str, Any], config: Destination) -> Outcome:
        return await asyncio.to_thread(self._send, delivery, config)

    async def close(self) -> None:
        pass


class MockConnector:
    async def send(self, delivery: dict[str, Any], config: Destination) -> Outcome:
        await asyncio.sleep(config.mock_latency_ms / 1000)
        if config.mock_error_rate:
            seed = f"{delivery['id']}:{delivery['attempts']}".encode()
            sample = int.from_bytes(hashlib.sha256(seed).digest()[:4], "big") / 2**32
            if sample < config.mock_error_rate:
                return Outcome("retry", "Simulated destination failure")
        if delivery["cycle_attempts"] <= config.fail_first:
            return Outcome("retry", "Injected transient failure")
        return Outcome("succeeded", receipt={"simulated": True})

    async def close(self) -> None:
        pass


class KafkaConnector:
    def __init__(self) -> None:
        self.producers: dict[str, Any] = {}
        self.lock = asyncio.Lock()

    async def send(self, delivery: dict[str, Any], config: Destination) -> Outcome:
        from aiokafka import AIOKafkaProducer

        async with self.lock:
            if config.endpoint not in self.producers:
                producer = AIOKafkaProducer(
                    bootstrap_servers=config.endpoint, enable_idempotence=True
                )
                try:
                    await asyncio.wait_for(producer.start(), config.timeout_seconds)
                except BaseException:
                    await producer.stop()
                    raise
                self.producers[config.endpoint] = producer
        producer = self.producers[config.endpoint]
        try:
            metadata = await asyncio.wait_for(
                producer.send_and_wait(
                    config.topic,
                    bytes(delivery["payload"]),
                    key=delivery["subject"].encode(),
                    headers=[
                        ("delivery_id", delivery["id"].encode()),
                        ("payload_hash", delivery["payload_hash"].encode()),
                    ],
                ),
                config.timeout_seconds,
            )
            return Outcome(
                "succeeded",
                receipt={
                    "topic": metadata.topic,
                    "partition": metadata.partition,
                    "offset": metadata.offset,
                },
            )
        except Exception as exc:
            # Kafka producer idempotence doesn't span a new producer after a crash.
            return Outcome("uncertain", f"Kafka acknowledgement unavailable: {type(exc).__name__}")

    async def close(self) -> None:
        for producer in self.producers.values():
            await producer.stop()


class LegacyConnector:
    """Reuse live gRPC, RabbitMQ and database adapters with conservative recovery."""

    async def send(self, delivery: dict[str, Any], config: Destination) -> Outcome:
        from durable_engine.config.models import SinkConfig
        from durable_engine.sinks.sink_factory import SinkFactory

        sink = SinkFactory.create(
            config.name,
            SinkConfig(
                type=config.kind,
                mode="live",
                endpoint=config.endpoint,
                transformer=config.format,
                timeout_seconds=max(1, int(config.timeout_seconds)),
                topic=config.topic,
                grpc_service=config.grpc_service,
                grpc_method=config.grpc_method,
                mq_type=config.mq_type,
                keyspace=config.keyspace,
                table=config.table,
                db_type=config.db_type,
            ),
        )
        try:
            await sink.connect()
            result = await sink.send(bytes(delivery["payload"]))
            return Outcome("succeeded" if result.success else "uncertain", result.error or "")
        finally:
            await sink.close()

    async def close(self) -> None:
        pass
