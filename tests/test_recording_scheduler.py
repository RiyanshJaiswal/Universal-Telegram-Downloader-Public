from __future__ import annotations

import asyncio
import tempfile
import time
import unittest
from datetime import datetime
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

from recording_scheduler import IST, WATCH_SECONDS, RecordingScheduler, parse_schedule


class ScheduleParsingTests(unittest.TestCase):
    def test_midnight_rollover(self):
        now = datetime(2026, 11, 29, 23, 0, tzinfo=IST)
        row = parse_schedule(["https://example.com/live", "10", "01:00", "720p", "confirm"], now)
        self.assertEqual(row["delay"], 600)
        self.assertEqual(datetime.fromtimestamp(row["expires"], IST).day, 30)
        self.assertEqual(datetime.fromtimestamp(row["expires"], IST).hour, 1)

    def test_permission_confirmation_required(self):
        with self.assertRaises(ValueError):
            parse_schedule(["https://example.com/live", "10", "+60", "720p"])

    def test_duration(self):
        row = parse_schedule(["https://example.com/live", "0", "+60", "original", "confirm"])
        self.assertEqual(row["duration"], 3600)
        now = datetime(2026, 12, 13, 9, 30, tzinfo=IST)
        row = parse_schedule(["https://example.com/live", "0", "+60", "original", "confirm"], now)
        self.assertEqual(row["expires"], now.timestamp() + 7 * 86400)
        self.assertEqual(WATCH_SECONDS, 7 * 86400)


class RecordingSchedulerTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.path = Path(self.tmp.name) / "schedules.json"
        self.process = SimpleNamespace(returncode=None)
        self.job = SimpleNamespace(process=self.process, stop_requested=False)
        self.probe = AsyncMock(return_value=True)
        self.start = AsyncMock(return_value=self.job)
        self.stop = AsyncMock()
        self.notify = AsyncMock()
        self.manager = RecordingScheduler(self.path, self.probe, self.start, self.stop, self.notify, lambda: True, lambda owner: owner == 1)

    async def asyncTearDown(self):
        await self.manager.shutdown()
        self.tmp.cleanup()

    def spec(self, **kwargs):
        return dict(url="https://example.com/live", delay=0, expires=time.time()+60, duration=None, quality="720p", **{}) | kwargs

    async def test_start_and_automatic_stop(self):
        key = self.manager.add(1, 1, self.spec(duration=0.03))
        task = self.manager.tasks[key]
        await asyncio.wait_for(task, timeout=2)
        self.start.assert_awaited_once()
        self.stop.assert_awaited_once_with(self.job)
        self.assertTrue(self.job.stop_requested)
        self.assertNotIn(key, self.manager.rows)

    async def test_slow_public_probe_can_resume_before_expiry(self):
        # The first two media endpoints time out, then a later one verifies.
        # Advance only the event loop clock to avoid a real 50-second sleep.
        loop = asyncio.get_running_loop()
        real_clock = loop.time
        offset = 0

        async def slow_probe(url):
            nonlocal offset
            offset += 50
            await asyncio.sleep(0.001)
            return True

        self.manager.probe = slow_probe
        self.manager.settle = AsyncMock()
        with patch.object(loop, "time", lambda: real_clock() + offset):
            key = self.manager.add(1, 1, self.spec(
                duration=120, expires=time.time() + 600,
                recorded_seconds=60, resume_public=True))
            try:
                for _ in range(20):
                    await asyncio.sleep(0.005)
                    if self.start.await_count:
                        break
                self.start.assert_awaited_once()
                self.assertEqual(self.manager.rows[key]["recorded_seconds"], 60)
            finally:
                await self.manager.cancel(1, key)

    async def test_offline_then_online_delay_and_cancel(self):
        self.probe.side_effect = [False, True, True, True, True]
        with patch("recording_scheduler.POLL_SECONDS", 0.02):
            key = self.manager.add(1, 1, self.spec(delay=0.025))
            await asyncio.sleep(0.025)
            self.start.assert_not_awaited()
            for _ in range(50):
                if key in self.manager.jobs:
                    break
                await asyncio.sleep(0.02)
            self.start.assert_awaited_once()
            self.assertFalse(await self.manager.cancel(2, key))
            self.assertTrue(await self.manager.cancel(1, key))
            self.stop.assert_awaited_once_with(self.job)

    async def test_edit_waiting_schedule_and_owner_isolation(self):
        self.probe.return_value = False
        key = self.manager.add(1, 1, self.spec(delay=600, duration=900))
        with self.assertRaises(ValueError):
            self.manager.update(2, key, "delay", 0)
        self.manager.update(1, key, "delay", 7)
        self.manager.update(1, key, "duration", 31)
        self.manager.update(1, key, "quality", "1080p")
        self.assertEqual(self.manager.rows[key]["delay"], 420)
        self.assertEqual(self.manager.rows[key]["duration"], 1860)
        self.assertEqual(self.manager.rows[key]["quality"], "1080p")
        with self.assertRaises(ValueError):
            self.manager.update(1, key, "duration", 0)
        await self.manager.cancel(1, key)

    async def test_extend_expiry_preserves_saved_progress_and_persists(self):
        self.probe.return_value = False
        key = self.manager.add(1, 1, self.spec(duration=43200, recorded_seconds=15744))
        original = dict(self.manager.rows[key])
        with self.assertRaises(ValueError):
            self.manager.extend_expiry(2, key)
        self.assertEqual(self.manager.rows[key], original)
        expiry = self.manager.extend_expiry(1, key)
        self.assertEqual(expiry, original["expires"] + 7 * 86400)
        self.assertEqual(self.manager.rows[key], dict(original, expires=expiry))
        with patch.object(self.manager, "save", side_effect=OSError("disk failure")):
            with self.assertRaises(OSError):
                self.manager.extend_expiry(1, key)
        self.assertEqual(self.manager.rows[key]["expires"], expiry)
        await self.manager.shutdown()
        self.manager = RecordingScheduler(self.path, self.probe, self.start,
                                          self.stop, self.notify, lambda: True, lambda owner: owner == 1)
        self.manager.restore()
        self.assertEqual(self.manager.rows[key], dict(original, expires=expiry))
        await self.manager.cancel(1, key)

    async def test_extension_rejects_fixed_stop_and_expired_schedules(self):
        fixed = self.manager.add(1, 1, self.spec())
        with self.assertRaises(ValueError):
            self.manager.extend_expiry(1, fixed)
        expired = self.manager.add(1, 1, self.spec(duration=43200, expires=time.time() - 1))
        with self.assertRaises(ValueError):
            self.manager.extend_expiry(1, expired)
        await self.manager.cancel(1, fixed)
        await self.manager.cancel(1, expired)

    async def test_active_duration_edit_and_stop(self):
        key = self.manager.add(1, 1, self.spec(duration=120))
        task = self.manager.tasks[key]
        for _ in range(100):
            if key in self.manager.started_at:
                break
            await asyncio.sleep(0.01)
        self.assertIn(key, self.manager.started_at)
        with self.assertRaises(ValueError):
            self.manager.update(1, key, "quality", "1080p")
        self.manager.started_at[key] = time.monotonic() - 61
        self.manager.update(1, key, "duration", 1)
        await asyncio.wait_for(task, timeout=2)
        self.stop.assert_awaited_once_with(self.job)

    async def test_early_valid_clip_resumes_only_after_fresh_public_probe(self):
        # A synthetic permitted stream ends after a validated 20-second clip.
        first = SimpleNamespace(process=SimpleNamespace(returncode=0), stop_requested=False, ended_early=True)
        second = SimpleNamespace(process=SimpleNamespace(returncode=None), stop_requested=False, ended_early=False)
        self.start.side_effect = [first, second]
        self.probe.side_effect = [True, False, True]
        self.manager.settle = AsyncMock(return_value=20.0)
        self.manager.label = lambda url: "Authorized stream"
        with patch("recording_scheduler.POLL_SECONDS", 0.01):
            key = self.manager.add(1, 1, self.spec(duration=20.03, resume_public=True, recorded_seconds=0))
            await asyncio.wait_for(self.manager.tasks[key], timeout=2)
        self.assertEqual(self.start.await_count, 2)
        self.assertEqual(self.probe.await_count, 3)
        self.manager.settle.assert_awaited_once_with(first)
        self.stop.assert_awaited_once_with(second)
        messages = [call.args[1] for call in self.notify.await_args_list]
        self.assertTrue(any("recording resumed" in message for message in messages))
        self.assertTrue(all("Authorized stream" in message and key not in message for message in messages))
        self.assertNotIn(key, self.manager.rows)

    async def test_simulated_30_second_private_interval_never_records(self):
        # Entirely synthetic: no real URLs, platform requests, or recording
        # processes. Advance a virtual clock rather than sleeping for 30 seconds.
        clock = SimpleNamespace(now=1000.0)
        fake_time = SimpleNamespace(time=lambda: clock.now, monotonic=lambda: clock.now)
        starts = []
        probes = []
        gap_start = 1015.0
        public_again = gap_start + 30.0
        first = SimpleNamespace(process=SimpleNamespace(returncode=0),
                                stop_requested=False, ended_early=True)
        second = SimpleNamespace(process=SimpleNamespace(returncode=None),
                                 stop_requested=False, ended_early=False)

        async def probe(url):
            available = not (gap_start <= clock.now < public_again)
            probes.append((clock.now, available))
            if not available:
                self.assertEqual(len(starts), 1)
                self.assertFalse(self.manager.jobs)
            return available

        async def start(row):
            self.assertFalse(gap_start <= clock.now < public_again)
            starts.append(clock.now)
            if len(starts) == 1:
                clock.now += 15
                return first
            return second

        async def advance(key, seconds):
            clock.now += seconds

        self.manager.probe = AsyncMock(side_effect=probe)
        self.manager.start = AsyncMock(side_effect=start)
        self.manager.settle = AsyncMock(return_value=15.0)
        self.manager.wait_for_change = advance
        with patch("recording_scheduler.time", fake_time), patch("recording_scheduler.POLL_SECONDS", 10):
            key = self.manager.add(1, 1, self.spec(
                expires=1200.0, duration=30.0, resume_public=True, recorded_seconds=0))
            task = self.manager.tasks[key]
            await asyncio.wait_for(task, timeout=2)

        self.assertEqual(starts, [1000.0, public_again])
        self.assertEqual(probes, [(1000.0, True), (1025.0, False),
                                  (1035.0, False), (1045.0, True)])
        self.manager.settle.assert_awaited_once_with(first)
        self.stop.assert_awaited_once_with(second)
        self.assertTrue(second.stop_requested)
        self.assertEqual(clock.now, public_again + 15.0)
        self.assertNotIn(key, self.manager.rows)

    async def test_explicit_stop_does_not_resume(self):
        self.job.process.returncode = 0
        self.job.stop_requested = True
        self.manager.settle = AsyncMock(return_value=20.0)
        key = self.manager.add(1, 1, self.spec(duration=60, resume_public=True))
        await asyncio.wait_for(self.manager.tasks[key], timeout=2)
        self.manager.settle.assert_not_awaited()
        self.start.assert_awaited_once()
        self.assertNotIn(key, self.manager.rows)

    async def test_unverified_early_clip_does_not_resume(self):
        self.job.process.returncode = 1
        self.job.ended_early = True
        self.manager.settle = AsyncMock(return_value=0.0)
        key = self.manager.add(1, 1, self.spec(duration=60, resume_public=True))
        await asyncio.wait_for(self.manager.tasks[key], timeout=2)
        self.start.assert_awaited_once()
        self.assertNotIn(key, self.manager.rows)

    async def test_waiting_resume_persists_remaining_duration(self):
        self.job.process.returncode = 0
        self.job.ended_early = True
        self.manager.settle = AsyncMock(return_value=15.0)
        self.probe.side_effect = [True, False]
        key = self.manager.add(1, 1, self.spec(duration=60, resume_public=True))
        for _ in range(100):
            if self.manager.rows[key].get("recorded_seconds") == 15:
                break
            await asyncio.sleep(0.01)
        self.assertEqual(self.manager.rows[key]["recorded_seconds"], 15)
        self.assertEqual(self.manager.rows[key]["state"], "waiting")
        self.assertEqual(self.manager.effective_delay(self.manager.rows[key]), 0)
        await self.manager.shutdown()
        self.manager = RecordingScheduler(self.path, AsyncMock(return_value=False), self.start,
                                          self.stop, self.notify, lambda: True, lambda owner: owner == 1,
                                          settle=AsyncMock())
        self.manager.restore()
        self.assertEqual(self.manager.rows[key]["recorded_seconds"], 15)
        self.assertTrue(await self.manager.cancel(1, key))

    async def test_pending_schedule_survives_shutdown(self):
        self.probe.return_value = False
        key = self.manager.add(1, 1, self.spec(delay=10))
        await self.manager.shutdown()
        self.manager = RecordingScheduler(self.path, self.probe, self.start, self.stop, self.notify, lambda: True, lambda owner: owner == 1)
        self.manager.restore()
        self.assertIn(key, self.manager.rows)
        self.assertIn(key, self.manager.tasks)
        self.assertTrue(await self.manager.cancel(1, key))
        self.start.assert_not_awaited()
