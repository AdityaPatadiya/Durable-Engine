"""A real attachable receiver: order projection and receipt commit together.

Run: python examples/order_service.py --port 8090
This example demonstrates a contract; it is not a complete commerce service.
"""

from __future__ import annotations

import argparse
import asyncio
import hashlib
import hmac
import json
import os
import re
import sqlite3
import time
from pathlib import Path

from aiohttp import web


def create_app(path: Path, *, drop_first_response: bool = False) -> web.Application:
    path.parent.mkdir(parents=True, exist_ok=True)
    token = os.environ.get("ORDER_SERVICE_TOKEN", "")
    secret = os.environ.get("ORDER_SERVICE_SIGNING_SECRET", "")
    dropped: set[str] = set()
    with sqlite3.connect(path) as db:
        db.executescript("""
            CREATE TABLE IF NOT EXISTS orders(
                order_id TEXT PRIMARY KEY, version INTEGER NOT NULL, status TEXT NOT NULL,
                data TEXT NOT NULL);
            CREATE TABLE IF NOT EXISTS receipts(
                delivery_id TEXT PRIMARY KEY, payload_hash TEXT NOT NULL, receipt TEXT NOT NULL);
        """)

    @web.middleware
    async def authorize(request, handler):
        if token and not hmac.compare_digest(
            request.headers.get("Authorization", ""), "Bearer " + token
        ):
            return web.json_response({"error": "Bearer token required"}, status=401)
        return await handler(request)

    app = web.Application(client_max_size=2 * 1024 * 1024, middlewares=[authorize])

    def commit(delivery_id: str, payload_hash: str, data: dict) -> dict:
        with sqlite3.connect(path, timeout=10) as db:
            db.execute("PRAGMA synchronous=FULL")
            db.execute("BEGIN IMMEDIATE")
            existing = db.execute(
                "SELECT payload_hash,receipt FROM receipts WHERE delivery_id=?", (delivery_id,)
            ).fetchone()
            if existing:
                if existing[0] != payload_hash:
                    raise ValueError("Idempotency key already belongs to different bytes")
                return json.loads(existing[1])
            old = db.execute(
                "SELECT version FROM orders WHERE order_id=?", (data["order_id"],)
            ).fetchone()
            effect = "ignored_stale" if old and old[0] >= data["version"] else "applied"
            if effect == "applied":
                db.execute(
                    "INSERT INTO orders VALUES(?,?,?,?) ON CONFLICT(order_id) DO UPDATE "
                    "SET version=excluded.version,status=excluded.status,data=excluded.data",
                    (data["order_id"], data["version"], data["status"], json.dumps(data)),
                )
            receipt = {
                "delivery_id": delivery_id,
                "payload_hash": payload_hash,
                "status": "committed",
                "effect": effect,
                "order_id": data["order_id"],
            }
            db.execute(
                "INSERT INTO receipts VALUES(?,?,?)",
                (delivery_id, payload_hash, json.dumps(receipt)),
            )
            return receipt

    async def inbox(request):
        body = await request.read()
        delivery_id = request.headers.get("X-Delivery-ID", "")
        payload_hash = hashlib.sha256(body).hexdigest()
        if not re.fullmatch(r"[0-9a-f]{64}", delivery_id) or not hmac.compare_digest(
            payload_hash, request.headers.get("X-Payload-SHA256", "")
        ):
            return web.json_response(
                {"error": "Invalid delivery identity or payload hash"}, status=400
            )
        if secret:
            timestamp = request.headers.get("X-Engine-Timestamp", "")
            try:
                fresh = abs(time.time() - int(timestamp)) <= 300
            except ValueError:
                fresh = False
            expected = hmac.new(
                secret.encode(), timestamp.encode() + b"." + body, hashlib.sha256
            ).hexdigest()
            if not fresh or not hmac.compare_digest(
                expected, request.headers.get("X-Engine-Signature", "")
            ):
                return web.json_response({"error": "Invalid or expired signature"}, status=401)
        try:
            envelope = json.loads(body)
            data = envelope.get("data", envelope)
            if (
                not isinstance(data, dict)
                or not isinstance(data.get("order_id"), str)
                or not data["order_id"]
            ):
                raise ValueError("order_id is required")
            if type(data.get("version")) is not int or data["version"] < 0:
                raise ValueError("version must be a nonnegative integer")
            if not isinstance(data.get("status"), str) or not data["status"]:
                raise ValueError("status is required")
            receipt = await asyncio.to_thread(commit, delivery_id, payload_hash, data)
        except (ValueError, TypeError, AttributeError) as exc:
            return web.json_response({"error": str(exc)}, status=400)
        if drop_first_response and delivery_id not in dropped:
            dropped.add(delivery_id)
            request.transport.close()
        return web.json_response(receipt)

    async def lookup(request):
        def read():
            with sqlite3.connect(path) as db:
                return db.execute(
                    "SELECT receipt FROM receipts WHERE delivery_id=?",
                    (request.match_info["delivery_id"],),
                ).fetchone()

        row = await asyncio.to_thread(read)
        if not row:
            raise web.HTTPNotFound()
        return web.json_response(json.loads(row[0]))

    async def orders(request):
        def read():
            with sqlite3.connect(path) as db:
                return [
                    json.loads(row[0])
                    for row in db.execute("SELECT data FROM orders ORDER BY order_id LIMIT 100")
                ]

        return web.json_response({"orders": await asyncio.to_thread(read)})

    app.router.add_post("/inbox", inbox)
    app.router.add_get("/receipts/{delivery_id}", lookup)
    app.router.add_get("/orders", orders)
    return app


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--port", type=int, default=8090)
    parser.add_argument("--data", type=Path, default=Path("output/platform/order-service.sqlite3"))
    parser.add_argument(
        "--drop-first-response", action="store_true", help="Explicit local failure experiment"
    )
    args = parser.parse_args()
    web.run_app(
        create_app(args.data, drop_first_response=args.drop_first_response),
        host="127.0.0.1",
        port=args.port,
    )
