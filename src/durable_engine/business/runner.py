"""Continuously advance ready business steps and scheduled synchronizations."""

from __future__ import annotations

import asyncio
import contextlib

from durable_engine.business.connectors import ActionResult, Actions
from durable_engine.business.store import BusinessStore
from durable_engine.durable.models import digest


class BusinessRunner:
    def __init__(self, store: BusinessStore):
        self.store = store
        self.actions = Actions(store)
        self.stop_event = asyncio.Event()
        self.error: str | None = None

    async def loop(self) -> None:
        while not self.stop_event.is_set():
            job = await asyncio.to_thread(self.store.claim, "business-worker")
            if job:
                if not await asyncio.to_thread(self.store.sending, job):
                    continue
                try:
                    async with asyncio.timeout(65):
                        import json

                        result = await self.actions.execute(
                            json.loads(job["connection"]),
                            job["request"],
                            digest(job["run_id"] + ":" + job["id"]),
                        )
                except (TimeoutError, ValueError, KeyError, TypeError) as exc:
                    result = ActionResult("uncertain", error=type(exc).__name__, ambiguous=True)
                await asyncio.to_thread(
                    self.store.finish,
                    job,
                    result.state,
                    result.output,
                    result.error,
                    result.ambiguous,
                )
            else:
                with contextlib.suppress(TimeoutError):
                    await asyncio.wait_for(self.stop_event.wait(), 0.15)

    async def run(self) -> None:
        from durable_engine.business.sync import SyncRunner

        sync = SyncRunner(self.store, self.actions, self.stop_event)
        tasks = [asyncio.create_task(self.loop()) for _ in range(4)] + [
            asyncio.create_task(sync.run())
        ]
        try:
            await asyncio.gather(*tasks)
        except Exception as exc:
            self.error = type(exc).__name__
            raise
        finally:
            self.stop_event.set()
            for task in tasks:
                task.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)
            await self.actions.close()

    def stop(self) -> None:
        self.stop_event.set()
