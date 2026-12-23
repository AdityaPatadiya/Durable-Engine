"""Source adapters with stable identities and acknowledgement after persistence."""

from __future__ import annotations

import csv
import hashlib
import hmac
import json
import os
import time
from collections.abc import Iterator
from io import TextIOBase
from pathlib import Path
from typing import Any

import httpx

from durable_engine.durable.models import Event, canonical, digest
from durable_engine.durable.store import Journal

INTELLIFIM_TOPICS = {
    "events.normalized": "event_id",
    "events.correlated": "correlation_id",
    "events.scored": "score_id",
    "threat.scores": "update_id",
}


def jsonl_rows(text: TextIOBase) -> Iterator[dict[str, Any]]:
    while line := text.readline(1024 * 1024 + 2):
        if len(line) > 1024 * 1024:
            raise ValueError("A JSONL line must be at most 1 MiB characters")
        if line.strip():
            yield json.loads(line)


def intellifim_event(topic: str, payload: dict[str, Any], validate_schema: bool = False) -> Event:
    if topic not in INTELLIFIM_TOPICS:
        raise ValueError(f"Unsupported IntelliFIM topic: {topic}")
    field = INTELLIFIM_TOPICS[topic]
    if not isinstance(payload, dict) or not payload.get(field):
        raise ValueError(f"IntelliFIM {topic} requires {field}")
    if validate_schema:
        from intellifim_schemas import (
            CanonicalEvent,
            CorrelatedEvent,
            ScoredEvent,
            ThreatScoreUpdate,
        )

        schema = {
            "events.normalized": CanonicalEvent,
            "events.correlated": CorrelatedEvent,
            "events.scored": ScoredEvent,
            "threat.scores": ThreatScoreUpdate,
        }[topic]
        schema.model_validate(payload)
    host = payload.get("host_id", payload.get("triggering_event", {}).get("host_id", ""))
    return Event(
        id=str(payload[field]),
        source=f"urn:intellifim:{topic}",
        type=f"intellifim.{topic}",
        subject=str(host),
        data=payload,
    )


async def bridge_intellifim(
    bootstrap: str,
    url: str,
    pipeline: str,
    group: str,
    topics: list[str],
    token: str = "",
    limit: int = 0,
    validate_schema: bool = False,
) -> int:
    from aiokafka import AIOKafkaConsumer, TopicPartition

    consumer = AIOKafkaConsumer(
        *topics,
        bootstrap_servers=bootstrap,
        group_id=group,
        enable_auto_commit=False,
        auto_offset_reset="earliest",
        max_poll_records=1,
        max_poll_interval_ms=300_000,
    )
    count = 0
    await consumer.start()
    try:
        async with httpx.AsyncClient(timeout=10, trust_env=False) as client:
            async for message in consumer:
                event = intellifim_event(message.topic, json.loads(message.value), validate_schema)
                body = canonical(event.model_dump(mode="json", exclude_none=True)).encode()
                headers = {"Authorization": "Bearer " + token} if token else {}
                headers["Content-Type"] = "application/json"
                secret = os.environ.get("DURABLE_ENGINE_INGRESS_SECRET", "")
                if secret:
                    timestamp = str(int(time.time()))
                    headers["X-Engine-Timestamp"] = timestamp
                    headers["X-Engine-Signature"] = hmac.new(
                        secret.encode(), timestamp.encode() + b"." + body, hashlib.sha256
                    ).hexdigest()
                # Stop on rejection rather than silently skipping a poison message.
                # Temporary failures leave the Kafka offset uncommitted for restart.
                response = await client.post(
                    f"{url.rstrip('/')}/v1/pipelines/{pipeline}/events",
                    content=body,
                    headers=headers,
                )
                response.raise_for_status()
                if response.json().get("durable") is not True:
                    raise RuntimeError("Engine did not acknowledge durable acceptance")
                # Never commit prefetched offsets belonging to other partitions.
                await consumer.commit(
                    {TopicPartition(message.topic, message.partition): message.offset + 1}
                )
                count += 1
                if limit and count >= limit:
                    break
    finally:
        await consumer.stop()
    return count


def fixed_rows(text: TextIOBase, columns: str) -> Iterator[dict[str, Any]]:
    from durable_engine.config.models import FixedWidthConfig
    from durable_engine.ingestion.fixed_width import FixedWidthFileReader

    fields = [entry.strip().split(":") for entry in columns.split(",")]
    if any(len(pair) != 2 or not pair[0] or not pair[1].isdigit() for pair in fields):
        raise ValueError("Use name:width pairs such as sku:12,quantity:4")
    names = [field[0] for field in fields]
    widths = [int(field[1]) for field in fields]
    if len(set(names)) != len(names) or min(widths) < 1 or sum(widths) > 1048576:
        raise ValueError("Use distinct field names and positive widths up to 1 MiB total")
    reader = FixedWidthFileReader(
        str(getattr(text, "name", "")),
        fw_config=FixedWidthConfig(column_names=names, column_widths=widths),
    )
    for line in text:
        line = line.rstrip("\r\n")
        if line.strip():
            if len(line) != sum(widths):
                raise ValueError("Line does not match configured widths")
            yield reader._parse_line(line)


def ingest_file(
    journal: Journal,
    pipeline: str,
    path: Path,
    file_type: str = "auto",
    *,
    columns: str = "",
    event_type: str = "file.record",
    upload: bool = False,
) -> dict[str, Any]:
    """Streaming import with a content fingerprint and atomic per-record checkpoint.

    Files must be immutable during import. We verify the open file's identity
    again after streaming; use a copied snapshot for sources being edited.
    """
    resolved = path.resolve(strict=True)
    file_type = resolved.suffix.lstrip(".").lower() if file_type == "auto" else file_type
    if file_type not in {"csv", "jsonl", "fixed_width"}:
        raise ValueError("Durable file imports support csv, jsonl and fixed_width")
    hasher = hashlib.sha256()
    with resolved.open("rb") as handle:
        before = resolved.stat()
        for chunk in iter(lambda: handle.read(1024 * 1024), b""):
            hasher.update(chunk)
        fingerprint = hasher.hexdigest()
        if file_type != "fixed_width":
            columns = ""
        identity_fields = [pipeline, "upload" if upload else str(resolved), fingerprint, file_type]
        if columns or event_type != "file.record":
            identity_fields.extend([columns, event_type])
        identity = digest(canonical(identity_fields))
        offset = journal.file_offset(identity)
        handle.seek(0)
        import io

        text = io.TextIOWrapper(handle, encoding="utf-8-sig", newline="")
        rows = (
            csv.DictReader(text)
            if file_type == "csv"
            else fixed_rows(text, columns)
            if file_type == "fixed_width"
            else jsonl_rows(text)
        )
        accepted = 0
        skipped = 0
        for number, data in enumerate(rows, 1):
            if number <= offset:
                skipped += 1
                continue
            if not isinstance(data, dict):
                raise ValueError(f"Record {number} must be a JSON object")
            event = Event(
                id=str(number),
                source=f"urn:file:sha256:{fingerprint}",
                type=event_type,
                subject=str(data.get("id", data.get("pallet_id", ""))),
                data=data,
            )
            journal.accept(pipeline, event, checkpoint=(identity, number))
            accepted += 1
        after = resolved.stat()
        if (before.st_size, before.st_mtime_ns, before.st_ino) != (
            after.st_size,
            after.st_mtime_ns,
            after.st_ino,
        ):
            raise RuntimeError("Source changed during import; use an immutable file snapshot")
    return {
        "accepted": accepted,
        "resumed_past": skipped,
        "fingerprint": fingerprint,
        "checkpoint": identity,
    }
