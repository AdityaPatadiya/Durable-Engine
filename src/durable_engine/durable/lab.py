"""Executable correctness demonstrations using real processes, HTTP and SQLite."""

from __future__ import annotations

import asyncio
import json
import os
import sqlite3
import sys
import time
import uuid
from pathlib import Path
from typing import Any

from aiohttp import web

from durable_engine.durable.models import Destination, Event, Pipeline
from durable_engine.durable.store import Journal
from durable_engine.durable.worker import Worker


async def run_lab(output: Path) -> dict[str, Any]:
    directory = (await asyncio.to_thread(output.resolve)) / uuid.uuid4().hex
    directory.mkdir(parents=True)
    checks = []

    def check(name: str, passed: bool, **evidence: Any) -> None:
        checks.append({"name": name, "passed": bool(passed), "evidence": evidence})

    # Real abrupt termination after the SQLite receiver commits, before journal finish.
    crash_dir = directory / "crash"
    journal = Journal(crash_dir)
    (crash_dir / ".lab-isolated").write_text(
        "Only this isolated directory permits crash injection.\n"
    )
    journal.put_pipeline(
        Pipeline(id="crash", name="Crash recovery", destinations=[Destination(name="archive")])
    )
    acceptance = journal.accept(
        "crash", Event(id="one", source="urn:lab", type="lab.crash", data={"value": 42})
    )
    delivery_id = acceptance["deliveries"][0]["id"]
    child = await asyncio.create_subprocess_exec(
        sys.executable,
        "-m",
        "durable_engine",
        "worker",
        "--data-dir",
        str(crash_dir),
        "--concurrency",
        "1",
        "--lab-crash-after-send",
        env={**os.environ, "DURABLE_ENGINE_LAB": "1"},
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE,
    )
    try:
        await asyncio.wait_for(child.communicate(), 20)
        before = journal.delivery(delivery_id)
        # Accelerate the recovery clock only in the lab: no 30-second UI wait.
        with journal.transaction() as db:
            db.execute(
                "UPDATE deliveries SET lease_until=? WHERE id=?", (time.time() - 1, delivery_id)
            )
            journal.audit(db, "lab.lease_clock_advanced", delivery_id, {"isolated": True})
        await Worker(journal).drain()
        after = journal.delivery(delivery_id)
        with sqlite3.connect(crash_dir / "receiver.sqlite3") as db:
            effects = db.execute("SELECT COUNT(*) FROM received").fetchone()[0]
        check(
            "Process dies after receiver commit; restart produces one effect",
            child.returncode == 86
            and before["state"] == "inflight"
            and after["state"] == "succeeded"
            and effects == 1,
            child_exit=child.returncode,
            before=before["state"],
            after=after["state"],
            attempts=after["attempts"],
            receiver_rows=effects,
            lease_clock="advanced in isolated lab after real process termination",
        )
        check(
            "Recovered journal remains internally consistent",
            journal.verify()["ok"],
            verification=journal.verify(),
        )
    finally:
        if child.returncode is None:
            child.kill()
            await child.wait()
        journal.close()

    # HTTP receiver persists an effect and receipt atomically, then loses its first response.
    receiver_db = directory / "http-receiver.sqlite3"
    with sqlite3.connect(receiver_db) as db:
        db.execute(
            "CREATE TABLE received(id TEXT PRIMARY KEY, hash TEXT NOT NULL, body BLOB NOT NULL)"
        )
    dropped: set[str] = set()

    async def receive(request: web.Request) -> web.Response:
        payload = await request.read()
        delivery_id = request.headers["X-Delivery-ID"]
        payload_hash = request.headers["X-Payload-SHA256"]
        with sqlite3.connect(receiver_db) as db:
            db.execute(
                "INSERT OR IGNORE INTO received VALUES(?,?,?)", (delivery_id, payload_hash, payload)
            )
        if delivery_id not in dropped:
            dropped.add(delivery_id)
            assert request.transport is not None
            request.transport.close()
        return web.json_response(
            {"delivery_id": delivery_id, "payload_hash": payload_hash, "status": "committed"}
        )

    async def receipt(request: web.Request) -> web.Response:
        delivery_id = request.match_info["delivery"]
        with sqlite3.connect(receiver_db) as db:
            row = db.execute("SELECT hash FROM received WHERE id=?", (delivery_id,)).fetchone()
        if not row:
            raise web.HTTPNotFound()
        return web.json_response(
            {"delivery_id": delivery_id, "payload_hash": row[0], "status": "committed"}
        )

    app = web.Application()
    app.router.add_post("/receive", receive)
    app.router.add_get("/receipts/{delivery}", receipt)
    runner = web.AppRunner(app)
    await runner.setup()
    site = web.TCPSite(runner, "127.0.0.1", 0)
    await site.start()
    port = runner.addresses[0][1]
    base = f"http://127.0.0.1:{port}"
    journal = Journal(directory / "lost-ack")
    try:
        for mode in ("none", "receipt"):
            pipeline_id = "http-" + mode
            journal.put_pipeline(
                Pipeline(
                    id=pipeline_id,
                    name="Lost acknowledgement",
                    destinations=[
                        Destination(
                            name="receiver",
                            kind="http",
                            endpoint=base + "/receive",
                            idempotency=mode,
                            receipt_url=base + "/receipts/{delivery_id}"
                            if mode == "receipt"
                            else "",
                            retry_base_seconds=0.03,
                        )
                    ],
                )
            )
            accepted = journal.accept(
                pipeline_id,
                Event(id="one", source="urn:lab", type="lab.lost-ack", data={"mode": mode}),
            )
            await Worker(journal).drain()
            result = journal.delivery(accepted["deliveries"][0]["id"])
            with sqlite3.connect(receiver_db) as db:
                count = db.execute(
                    "SELECT COUNT(*) FROM received WHERE id=?", (result["id"],)
                ).fetchone()[0]
            expected = "uncertain" if mode == "none" else "succeeded"
            check(
                "Lost HTTP response: "
                + (
                    "retain uncertainty without blind replay"
                    if mode == "none"
                    else "reconcile an atomic receiver receipt"
                ),
                result["state"] == expected and count == 1,
                mode=mode,
                state=result["state"],
                attempts=result["attempts"],
                receiver_effects=count,
            )
        # Tamper detection is demonstrated on an isolated copy of accepted payloads.
        with journal.transaction() as db:
            db.execute("UPDATE deliveries SET payload=? WHERE id=?", (b"corrupted", result["id"]))
        verified = journal.verify()
        check("Altered stored payload is detected", not verified["ok"], errors=verified["errors"])
    finally:
        journal.close()
        await runner.cleanup()

    report = {
        "ok": all(item["passed"] for item in checks),
        "checks": checks,
        "directory": str(directory),
        "completed_at": time.time(),
        "scope": (
            "Local process crash and network failure experiments; "
            "not a high-availability or power-loss certification"
        ),
    }
    (directory / "report.json").write_text(json.dumps(report, indent=2) + "\n")
    return report
