from __future__ import annotations

import importlib
import asyncio
import os
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock, patch

from telegram.error import TelegramError


_TEST_ROOT = tempfile.TemporaryDirectory(prefix="utd-delivery-tests-")
with patch.dict(
    os.environ,
    {
        "BOT_TOKEN": "test-token",
        "ALLOWED_TELEGRAM_USER_IDS": "123456789",
        "DOWNLOAD_DIR": _TEST_ROOT.name,
    },
):
    bot = importlib.import_module("bot")


class VideoAspectRatioMetadataTests(unittest.IsolatedAsyncioTestCase):
    def test_display_dimensions_apply_sample_aspect_ratio(self):
        probe = {
            "streams": [{
                "width": 720,
                "height": 576,
                "sample_aspect_ratio": "16:15",
            }]
        }
        self.assertEqual(bot.video_dimensions_from_probe(probe), (768, 576))

    def test_display_dimensions_swap_for_quarter_turn_rotation(self):
        probe = {
            "streams": [{
                "width": 1920,
                "height": 1080,
                "sample_aspect_ratio": "1:1",
                "side_data_list": [{"rotation": -90.0}],
            }]
        }
        self.assertEqual(bot.video_dimensions_from_probe(probe), (1080, 1920))

    def test_display_dimensions_fall_back_to_coded_dimensions(self):
        probe = {"streams": [{"width": 1280, "height": 720}]}
        self.assertEqual(bot.video_dimensions_from_probe(probe), (1280, 720))

    def test_invalid_or_missing_video_stream_returns_none(self):
        self.assertIsNone(bot.video_dimensions_from_probe({"streams": []}))
        self.assertIsNone(bot.video_dimensions_from_probe({"streams": [{"codec_type": "audio"}]}))

    async def test_single_video_upload_includes_display_dimensions(self):
        with tempfile.TemporaryDirectory() as temp_dir:
            video = Path(temp_dir) / "clip.mp4"
            video.write_bytes(b"video fixture")
            message = SimpleNamespace(reply_video=AsyncMock())
            update = SimpleNamespace(message=message)
            result = SimpleNamespace(
                path=video,
                additional_paths=(),
                title="Video",
                engine="fixture",
            )
            with (
                patch.object(bot, "settings", SimpleNamespace(max_file_size_mb=50)),
                patch.object(bot, "is_video_file", new=AsyncMock(return_value=True)),
                patch.object(bot, "get_video_display_dimensions", new=AsyncMock(return_value=(1920, 1080))),
            ):
                await bot.send_result(update, result)
            message.reply_video.assert_awaited_once()
            self.assertEqual(message.reply_video.await_args.kwargs["width"], 1920)
            self.assertEqual(message.reply_video.await_args.kwargs["height"], 1080)

    async def test_video_album_items_include_display_dimensions(self):
        with tempfile.TemporaryDirectory() as temp_dir:
            first = Path(temp_dir) / "01-first.mp4"
            second = Path(temp_dir) / "02-second.mp4"
            first.write_bytes(b"first video")
            second.write_bytes(b"second video")
            message = SimpleNamespace(reply_media_group=AsyncMock())
            update = SimpleNamespace(message=message)
            result = SimpleNamespace(
                path=first,
                additional_paths=(second,),
                title="Video album",
                engine="fixture",
            )
            with (
                patch.object(bot, "settings", SimpleNamespace(max_file_size_mb=50)),
                patch.object(bot, "is_video_file", new=AsyncMock(return_value=True)),
                patch.object(bot, "get_video_display_dimensions", new=AsyncMock(side_effect=[(1920, 1080), (1080, 1920)])),
            ):
                await bot.send_result(update, result)
            message.reply_media_group.assert_awaited_once()
            media = message.reply_media_group.await_args.kwargs["media"]
            self.assertEqual((media[0].width, media[0].height), (1920, 1080))
            self.assertEqual((media[1].width, media[1].height), (1080, 1920))


class PhotoUploadFallbackTests(unittest.IsolatedAsyncioTestCase):
    def _result(self, path: Path, additional_paths=()):
        return SimpleNamespace(
            path=path,
            additional_paths=tuple(additional_paths),
            title="Threads post",
            engine="threads",
        )

    async def test_oversized_single_photo_retries_as_document(self):
        with tempfile.TemporaryDirectory() as temp_dir:
            photo = Path(temp_dir) / "post.jpg"
            photo.write_bytes(b"image fixture")
            message = SimpleNamespace(
                reply_photo=AsyncMock(side_effect=TelegramError("Request Entity Too Large")),
                reply_document=AsyncMock(),
            )
            status = SimpleNamespace(edit_text=AsyncMock(), delete=AsyncMock())
            update = SimpleNamespace(message=message)

            with (
                patch.object(bot, "settings", SimpleNamespace(max_file_size_mb=50)),
                patch.object(bot, "is_video_file", new=AsyncMock(return_value=False)),
            ):
                sent = await bot.send_result(update, self._result(photo), status)

            self.assertTrue(sent)
            message.reply_photo.assert_awaited_once()
            message.reply_document.assert_awaited_once()
            self.assertEqual(message.reply_document.await_args.kwargs["filename"], "post.jpg")
            status.delete.assert_awaited_once()

    async def test_photo_size_error_in_album_retries_each_photo_as_document(self):
        with tempfile.TemporaryDirectory() as temp_dir:
            first = Path(temp_dir) / "01-first.jpg"
            second = Path(temp_dir) / "02-second.png"
            first.write_bytes(b"first image")
            second.write_bytes(b"second image")
            message = SimpleNamespace(
                reply_media_group=AsyncMock(
                    side_effect=TelegramError("Request Entity Too Large")
                ),
                reply_document=AsyncMock(),
            )
            status = SimpleNamespace(edit_text=AsyncMock(), delete=AsyncMock())
            update = SimpleNamespace(message=message)

            with (
                patch.object(bot, "settings", SimpleNamespace(max_file_size_mb=50)),
                patch.object(bot, "is_video_file", new=AsyncMock(return_value=False)),
            ):
                sent = await bot.send_result(
                    update, self._result(first, (second,)), status
                )

            self.assertTrue(sent)
            message.reply_media_group.assert_awaited_once()
            self.assertEqual(message.reply_document.await_count, 2)
            first_caption = message.reply_document.await_args_list[0].kwargs["caption"]
            second_caption = message.reply_document.await_args_list[1].kwargs["caption"]
            self.assertIn("Threads post", first_caption)
            self.assertIsNone(second_caption)

    async def test_non_size_photo_error_is_not_retried_as_document(self):
        with tempfile.TemporaryDirectory() as temp_dir:
            photo = Path(temp_dir) / "post.jpg"
            photo.write_bytes(b"image fixture")
            message = SimpleNamespace(
                reply_photo=AsyncMock(side_effect=TelegramError("IMAGE_PROCESS_FAILED")),
                reply_document=AsyncMock(),
            )
            update = SimpleNamespace(message=message)

            with (
                patch.object(bot, "settings", SimpleNamespace(max_file_size_mb=50)),
                patch.object(bot, "is_video_file", new=AsyncMock(return_value=False)),
            ):
                with self.assertRaises(TelegramError):
                    await bot.send_result(update, self._result(photo))

            message.reply_photo.assert_awaited_once()
            message.reply_document.assert_not_awaited()


class ConcurrentUpdateConfigurationTests(unittest.TestCase):
    def test_main_enables_bounded_concurrent_update_processing(self):
        builder = Mock()
        for method_name in (
            "application_class",
            "token",
            "post_init",
            "post_stop",
            "post_shutdown",
            "concurrent_updates",
            "media_write_timeout",
            "read_timeout",
            "write_timeout",
            "connect_timeout",
            "pool_timeout",
        ):
            getattr(builder, method_name).return_value = builder
        application = Mock()
        builder.build.return_value = application

        with patch.object(bot.Application, "builder", return_value=builder):
            bot.main()

        expected_limit = max(
            4,
            bot.settings.max_concurrent_downloads
            + bot.settings.max_concurrent_live_recordings
            + 4,
        )
        builder.application_class.assert_called_once_with(bot.GuardedApplication)
        builder.concurrent_updates.assert_called_once_with(expected_limit)
        application.run_polling.assert_called_once_with(drop_pending_updates=True)

class UploadProgressDisplayTests(unittest.IsolatedAsyncioTestCase):
    async def test_long_upload_shows_animation_and_completion(self):
        with tempfile.TemporaryDirectory() as tmp:
            media = Path(tmp) / "clip.bin"
            media.write_bytes(b"fixture")
            started = asyncio.Event()
            complete = asyncio.Event()

            async def pending_upload(**kwargs):
                started.set()
                await complete.wait()

            message = SimpleNamespace(reply_document=AsyncMock(side_effect=pending_upload))
            status = SimpleNamespace(edit_text=AsyncMock(), delete=AsyncMock())
            update = SimpleNamespace(message=message)
            result = bot.DownloadResult(
                media, "File", "fixture", "https://example.org/clip.bin"
            )
            with (
                patch.object(bot, "settings", SimpleNamespace(max_file_size_mb=50)),
                patch.object(bot, "is_video_file", new=AsyncMock(return_value=False)),
            ):
                task = asyncio.create_task(
                    bot.send_result(update, result, status, keep_status=True)
                )
                await asyncio.wait_for(started.wait(), timeout=1)
                await asyncio.sleep(0)
                snapshots = [call.args[0] for call in status.edit_text.await_args_list]
                self.assertTrue(any("Uploading to Telegram" in snap for snap in snapshots))
                complete.set()
                self.assertTrue(await asyncio.wait_for(task, timeout=1))
                self.assertIn("Completed", status.edit_text.await_args.args[0])
                status.delete.assert_not_awaited()
