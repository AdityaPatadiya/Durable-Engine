"""Workers claim persisted work; leases and fencing survive process termination."""

from __future__ import annotations

import asyncio
import contextlib
import os
import uuid
from typing import Any

from durable_engine.durable.connectors import (
    Connector,
    HttpConnector,
    KafkaConnector,
    LegacyConnector,
    MockConnector,
    Outcome,
    SqliteConnector,
)
from durable_engine.durable.models import Destination, digest
from durable_engine.durable.store import Journal


class Worker:
    def __init__(self, journal: Journal, concurrency: int = 8, fault_after_send: bool = False):
        if not 1 <= concurrency <= 64:
            raise ValueError("Worker concurrency must be between 1 and 64")
        self.journal = journal
        self.concurrency = concurrency
        self.id = f"worker-{os.getpid()}-{uuid.uuid4().hex[:8]}"
        self.stop_event = asyncio.Event()
        self.fault_after_send = fault_after_send
        self.connectors: dict[str, Connector] = {
            "http": HttpConnector(),
            "mock": MockConnector(),
            "sqlite": SqliteConnector(journal.directory),
            "kafka": KafkaConnector(),
            "grpc": LegacyConnector(),
            "mq": LegacyConnector(),
            "widecolumn": LegacyConnector(),
        }
        self.error: str | None = None

    async def execute(self, delivery: dict[str, Any]) -> None:
        config = Destination.model_validate_json(delivery["config"])
        if config.kind == "application" and config.kind not in self.connectors:
            from durable_engine.business.connectors import ApplicationConnector
            from durable_engine.business.store import BusinessStore

            store = await asyncio.to_thread(BusinessStore, self.journal)
            if config.kind not in self.connectors:
                self.connectors[config.kind] = ApplicationConnector(store)
        if digest(bytes(delivery["payload"])) != delivery["payload_hash"]:
            await asyncio.to_thread(
                self.journal.finish, delivery, "failed", "Stored payload integrity check failed"
            )
            return
        if not await asyncio.to_thread(self.journal.mark_sending, delivery):
            return
        try:
            async with asyncio.timeout(config.timeout_seconds * 2 + 1):
                outcome = await self.connectors[config.kind].send(delivery, config)
        except (ImportError, ValueError) as exc:
            outcome = Outcome("failed", str(exc))
        except Exception as exc:
            outcome = Outcome(
                "retry" if config.safe_to_repeat else "uncertain",
                f"Adapter failed: {type(exc).__name__}",
                ambiguous=True,
            )
        if self.fault_after_send:
            # Only enabled by the explicitly requested, isolated lab subprocess CLI.
            os._exit(86)
        await asyncio.to_thread(
            self.journal.finish,
            delivery,
            outcome.state,
            outcome.error,
            outcome.receipt,
            outcome.retry_after,
            outcome.ambiguous,
        )

    async def _loop(self) -> None:
        idle_delay = 0.05
        while not self.stop_event.is_set():
            delivery = await asyncio.to_thread(self.journal.claim, self.id)
            if delivery:
                idle_delay = 0.05
                await self.execute(delivery)
            else:
                with contextlib.suppress(TimeoutError):
                    await asyncio.wait_for(self.stop_event.wait(), idle_delay)
                idle_delay = min(0.5, idle_delay * 1.5)

    async def _heartbeat(self) -> None:
        while not self.stop_event.is_set():
            await asyncio.to_thread(self.journal.heartbeat, self.id)
            with contextlib.suppress(TimeoutError):
                await asyncio.wait_for(self.stop_event.wait(), 3)

    async def run(self) -> None:
        tasks = [asyncio.create_task(self._loop()) for _ in range(self.concurrency)]
        tasks.append(asyncio.create_task(self._heartbeat()))
        try:
            # Any journal failure terminates this worker rather than advertising health.
            await asyncio.gather(*tasks)
        except Exception as exc:
            self.error = f"{type(exc).__name__}: worker stopped"
            raise
        finally:
            self.stop_event.set()
            for task in tasks:
                task.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)
            for connector in self.connectors.values():
                await connector.close()

    def stop(self) -> None:
        self.stop_event.set()

    async def drain(self, timeout: float = 10) -> dict[str, Any]:  # noqa: ASYNC109
        """Run until no runnable work remains, or timeout. Used by CLI and experiments."""

        async def poll() -> None:
            while True:
                summary = await asyncio.to_thread(self.journal.summary)
                counts = summary["deliveries"]
                if not sum(counts.get(state, 0) for state in ("pending", "retry", "inflight")):
                    return
                await asyncio.sleep(0.03)

        task = asyncio.create_task(self.run())
        try:
            async with asyncio.timeout(timeout):
                polling = asyncio.create_task(poll())
                done, _ = await asyncio.wait({polling, task}, return_when=asyncio.FIRST_COMPLETED)
                if task in done:
                    await task
                await polling
        finally:
            self.stop()
            if "polling" in locals():
                polling.cancel()
                await asyncio.gather(polling, return_exceptions=True)
            await task
        return await asyncio.to_thread(self.journal.summary)
