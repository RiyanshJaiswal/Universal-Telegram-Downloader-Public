"""Synthetic rate-limit tests; no Telegram network requests."""
import asyncio
import unittest
from datetime import timedelta
from types import SimpleNamespace
from unittest.mock import AsyncMock

from telegram.error import RetryAfter, TelegramError
from telegram_progress import ProgressEditLimiter


class ProgressEditLimiterTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.now = 100.0
        self.gate = ProgressEditLimiter(clock=lambda: self.now)
        self.a = SimpleNamespace(edit_text=AsyncMock())
        self.b = SimpleNamespace(edit_text=AsyncMock())

    async def test_shared_cooldown_after_flood_and_resume_with_fresh_frame(self):
        self.a.edit_text.side_effect = RetryAfter(234)
        self.assertFalse(await self.gate.try_edit(self.a, "old frame"))
        for offset in (1, 10, 100, 234):
            self.now = 100 + offset
            self.assertFalse(await self.gate.try_edit(self.a, "discard"))
            self.assertFalse(await self.gate.try_edit(self.b, "discard"))
        self.a.edit_text.assert_awaited_once()
        self.b.edit_text.assert_not_awaited()
        self.now = 335
        self.assertTrue(await self.gate.try_edit(self.b, "fresh frame"))
        self.b.edit_text.assert_awaited_once_with("fresh frame")

    async def test_global_spacing(self):
        self.assertTrue(await self.gate.try_edit(self.a, "one"))
        self.assertFalse(await self.gate.try_edit(self.b, "two"))
        self.now += 1
        self.assertTrue(await self.gate.try_edit(self.b, "three"))

    async def test_timedelta_retry_after(self):
        err = RetryAfter(timedelta(seconds=15))
        self.a.edit_text.side_effect = err
        self.assertFalse(await self.gate.try_edit(self.a, "one"))
        self.now += 15
        self.assertFalse(await self.gate.try_edit(self.b, "two"))
        self.now += 1
        self.assertTrue(await self.gate.try_edit(self.b, "three"))

    async def test_inflight_edit_does_not_queue_other_updates(self):
        entered = asyncio.Event()
        release = asyncio.Event()
        async def edit(*args, **kwargs):
            entered.set()
            await release.wait()
        self.a.edit_text.side_effect = edit
        task = asyncio.create_task(self.gate.try_edit(self.a, "one"))
        await asyncio.wait_for(entered.wait(), 1)
        self.now += 20
        self.assertFalse(await self.gate.try_edit(self.b, "two"))
        self.b.edit_text.assert_not_awaited()
        release.set()
        self.assertTrue(await task)
        self.assertTrue(await self.gate.try_edit(self.b, "three"))

    async def test_cancellation_releases_gate(self):
        entered = asyncio.Event()
        async def edit(*args, **kwargs):
            entered.set()
            await asyncio.Event().wait()
        self.a.edit_text.side_effect = edit
        task = asyncio.create_task(self.gate.try_edit(self.a, "one"))
        await asyncio.wait_for(entered.wait(), 1)
        task.cancel()
        with self.assertRaises(asyncio.CancelledError):
            await task
        self.now += 1
        self.assertTrue(await self.gate.try_edit(self.b, "two"))

    async def test_other_errors_still_propagate(self):
        self.a.edit_text.side_effect = TelegramError("fixture")
        with self.assertRaises(TelegramError):
            await self.gate.try_edit(self.a, "one")
        self.now += 1
        self.assertTrue(await self.gate.try_edit(self.b, "two"))
