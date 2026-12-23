"""Continuously advance ready business steps and scheduled synchronizations."""

from __future__ import annotations

import asyncio
import contextlib

from durable_engine.business.connectors import Actions
from durable_engine.business.mail_worker import MailWorker
from durable_engine.business.store import BusinessStore


class BusinessRunner:
    def __init__(self, store: BusinessStore, mailbox: MailWorker | None = None):
        self.mailbox = mailbox or MailWorker(store)
        self.store = store
        self.actions = Actions(store)
        self.stop_event = asyncio.Event()
        self.error: str | None = None

    async def loop(self) -> None:
        while not self.stop_event.is_set():
            await asyncio.to_thread(self.store.advance)
            with contextlib.suppress(TimeoutError):
                await asyncio.wait_for(self.stop_event.wait(), 0.05)

    async def run(self) -> None:
        from durable_engine.business.sync import SyncRunner

        sync = SyncRunner(self.store, self.actions, self.stop_event)
        tasks = [
            asyncio.create_task(self.loop()),
            asyncio.create_task(sync.run()),
            asyncio.create_task(self.mailbox.run(self.stop_event)),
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
