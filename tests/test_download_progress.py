from __future__ import annotations

import importlib
import asyncio
from pathlib import Path
from datetime import datetime
from zoneinfo import ZoneInfo
import os
import tempfile
import unittest
from unittest.mock import AsyncMock, patch


_TEST_ROOT = tempfile.TemporaryDirectory(prefix="utd-progress-tests-")
with patch.dict(os.environ, {
    "BOT_TOKEN": "test-token",
    "ALLOWED_TELEGRAM_USER_IDS": "123456789",
    "DOWNLOAD_DIR": _TEST_ROOT.name,
}):
    bot = importlib.import_module("bot")


class DownloadProgressFormattingTests(unittest.TestCase):
    def test_formats_percentage_speed_and_eta(self):
        text = bot.format_download_progress({
            "downloaded_bytes": 134 * 1024 * 1024,
            "total_bytes": 200 * 1024 * 1024,
            "speed": 4.82 * 1024 * 1024,
            "eta": 18,
        })
        self.assertIn("67.0%", text)
        self.assertIn("4.82 MB/s", text)
        self.assertIn("00:18", text)
        self.assertIn("134.0 / 200.0 MB", text)

    def test_unknown_total_still_shows_speed_and_downloaded_size(self):
        text = bot.format_download_progress({
            "downloaded_bytes": 10 * 1024 * 1024,
            "total_bytes": 0,
            "speed": 2 * 1024 * 1024,
        })
        self.assertIn("2.00 MB/s", text)
        self.assertIn("10.0 MB", text)
        self.assertIn("Calculating total size", text)

class UnifiedProgressTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        # Formatting/animation tests use a short synthetic cadence; production
        # throttle and shared cooldown are tested separately.
        limiter = patch.object(bot, "progress_edit_limiter",
                               bot.ProgressEditLimiter(min_interval=0))
        limiter.start()
        self.addCleanup(limiter.stop)

    def test_unknown_upload_does_not_invent_percentage(self):
        first = bot.format_transfer_stage("uploading", 8 * 1024 * 1024, frame=0)
        next_frame = bot.format_transfer_stage("uploading", 8 * 1024 * 1024, frame=1)
        self.assertIn("Uploading to Telegram", first)
        self.assertIn("8.0 MB", first)
        self.assertNotIn("100%", first)
        self.assertNotEqual(first, next_frame)

    def test_recording_meter_is_storage_limit_not_stream_completion(self):
        with tempfile.TemporaryDirectory() as tmp:
            job = bot.LiveJob(
                job_id="test", process=None,
                output_dir=Path(tmp), source_url="https://example.org/live",
                title="Test live", log_path=Path(tmp) / "live.log", quality="720p",
            )
            (job.output_dir / "live.ts").write_bytes(b"x" * (1024 * 1024))
            start = datetime(2026, 11, 22, tzinfo=ZoneInfo("Asia/Kolkata"))
            text = bot.live_recording_status_text(job, start, 0, now_monotonic=5)
            self.assertIn("1.0 MB", text)
            self.assertIn("Storage limit used", text)
            self.assertIn("No fixed ETA", text)

    async def test_fallback_progress_when_site_has_no_progress_hook(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            (root / "clip.jpg").write_bytes(b"x" * 128)
            status = AsyncMock()
            done = asyncio.Event()
            worker = asyncio.create_task(
                bot.watch_download_progress(
                    root / "missing.json", status, done, root, interval=0.01
                )
            )
            await asyncio.sleep(0.04)
            done.set()
            await worker
            self.assertGreaterEqual(status.edit_text.await_count, 2)
            self.assertIn("Data on server", status.edit_text.await_args.args[0])
            self.assertIn("Unknown", status.edit_text.await_args.args[0])

    async def test_upload_animation_updates_and_finishes(self):
        status = AsyncMock()
        done = asyncio.Event()
        worker = asyncio.create_task(
            bot.watch_transfer_stage(
                status, done, "uploading", 1024 * 1024, interval=0.01
            )
        )
        await asyncio.sleep(0.04)
        done.set()
        await worker
        self.assertGreaterEqual(status.edit_text.await_count, 2)
        self.assertIn("Uploading to Telegram", status.edit_text.await_args.args[0])

    async def test_flood_cooldown_shared_by_all_three_progress_loops(self):
        from types import SimpleNamespace
        from telegram.error import RetryAfter

        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            upload_status = AsyncMock()
            upload_status.edit_text.side_effect = RetryAfter(234)
            download_status = AsyncMock()
            live_status = AsyncMock()
            done = asyncio.Event()
            job = bot.LiveJob(
                job_id="fixture", process=SimpleNamespace(returncode=None),
                output_dir=root, source_url="https://example.invalid/fixture",
                title="Fixture", log_path=root / "live.log", quality="720p",
            )
            worker = asyncio.create_task(
                bot.watch_transfer_stage(upload_status, done, "uploading", interval=0.01)
            )
            tasks = [worker]
            try:
                for _ in range(50):
                    if bot.progress_edit_limiter.cooldown_until > 0:
                        break
                    await asyncio.sleep(0.01)
                self.assertGreater(bot.progress_edit_limiter.cooldown_until, 0)
                tasks.extend([
                    asyncio.create_task(bot.watch_download_progress(
                        root / "missing.json", download_status, done, root, interval=0.01
                    )),
                    asyncio.create_task(bot.update_live_recording_status(
                        job, live_status, datetime.now(ZoneInfo("Asia/Kolkata")),
                        bot.time.monotonic(), done, interval=0.01
                    )),
                ])
                await asyncio.sleep(0.05)
                upload_status.edit_text.assert_awaited_once()
                download_status.edit_text.assert_not_awaited()
                live_status.edit_text.assert_not_awaited()
            finally:
                done.set()
                await asyncio.wait_for(asyncio.gather(*tasks), timeout=1)
