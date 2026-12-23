"""One-click guided examples. Only synthetic records in a fresh, private journal."""

from __future__ import annotations

import asyncio
import json
import tempfile
from pathlib import Path
from typing import Any

from durable_engine.business import documents, examples, templates
from durable_engine.business.store import BusinessStore
from durable_engine.durable.models import Event
from durable_engine.durable.store import ConflictError, Journal
from durable_engine.durable.worker import Worker


class Tour:
    def __init__(self) -> None:
        self.task: asyncio.Task[None] | None = None
        self.view: dict[str, Any] = {"state": "idle"}

    def start(self, kind: str) -> dict[str, Any]:
        if kind not in ("shipment", "security"):
            raise ValueError("Choose shipment or security")
        if self.task and not self.task.done():
            raise ConflictError("An example is running")
        self.view = {"state": "running", "kind": kind, "phase": "Starting isolated workspace"}
        self.task = asyncio.create_task(self.run(kind))
        return self.view

    async def run(self, kind: str) -> None:
        try:
            async with asyncio.timeout(45):
                with tempfile.TemporaryDirectory(prefix="durable-example-") as folder:
                    journal = Journal(folder)
                    worker = Worker(journal, concurrency=2)
                    task = asyncio.create_task(worker.run())
                    try:
                        await self.play(journal, Path(folder), kind == "shipment")
                    finally:
                        worker.stop()
                        await task
                        journal.close()
        except Exception as exc:
            self.view = {
                **self.view,
                "state": "failed",
                "error": str(exc)[:300] or type(exc).__name__,
            }

    async def play(self, journal: Journal, folder: Path, shipment: bool) -> None:
        store = BusinessStore(journal)
        templates.seed(store)
        examples.install(store, "example")
        field = "pallet_id" if shipment else "host_id"
        ref = "PALLET_001" if shipment else "HOST_001"
        partner = "demo-partner"
        journal.accept(
            "demo-sensors" if shipment else "demo-security",
            Event(
                id="sample",
                type="provenanceguard.alert.temperature"
                if shipment
                else "intellifim.events.normalized",
                source="urn:example",
                data={field: ref, "partner_id": partner},
            ),
        )
        run_id = store.runs()[0]["id"]
        report = {
            field: ref,
            **(
                {"decision": "hold", "inspector": "Example inspector"}
                if shipment
                else {
                    "verdict": "confirmed",
                    "analyst": "Example analyst",
                    "findings": "Unscheduled file change",
                }
            ),
        }
        while True:
            store.advance()
            run = store.run(run_id)
            case = store.case(run["case_id"])
            self.view = {
                **self.view,
                "run": run,
                "case": case,
                "phase": run["state"].replace("_", " "),
            }
            if run["state"] == "completed":
                self.view.update(state="completed", phase="Review and delivery complete")
                return
            if run["state"] in ("rejected", "attention"):
                raise ValueError("Example stopped for review")
            if run["state"] == "waiting_document":
                self.view["phase"] = "Uploading the example report"
                await asyncio.sleep(0.8)
                path = journal.directory / "documents" / "report.json"
                path.parent.mkdir(exist_ok=True)
                path.write_text(json.dumps(report))
                doc = await asyncio.to_thread(
                    documents.intake,
                    store,
                    path,
                    path.name,
                    "application/json",
                    case["id"],
                    partner,
                    case["requests"][0]["id"],
                    "example-partner",
                )
                self.view.update(phase="Checking the report against the request", document=doc)
                await asyncio.sleep(1.2)
                documents.review(
                    store,
                    doc["id"],
                    report,
                    "approve",
                    "Example verification",
                    "example-reviewer",
                    doc["version"],
                )
            if run["state"] == "waiting_approval":
                self.view["phase"] = "Simulating a manager’s approval"
                await asyncio.sleep(1.2)
                approval = store.approvals()[0]
                store.decide(
                    approval["id"],
                    "approve",
                    {},
                    "Example approval",
                    {"role": "admin", "id": "example-manager"},
                    approval["version"],
                )
            await asyncio.sleep(0.55)
