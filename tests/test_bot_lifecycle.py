from __future__ import annotations

import asyncio
import importlib
import os
import tempfile
import time
import unittest
from datetime import datetime
from zoneinfo import ZoneInfo
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock, patch


_TEST_ROOT = tempfile.TemporaryDirectory(prefix="utd-bot-tests-")
with patch.dict(
    os.environ,
    {
        "BOT_TOKEN": "test-token",
        "ALLOWED_TELEGRAM_USER_IDS": "123456789",
        "DOWNLOAD_DIR": _TEST_ROOT.name,
    },
):
    bot = importlib.import_module("bot")


class _MemoryStore:
    def __init__(self, record: dict):
        self.record = dict(record)
        self.record.setdefault("upload_attempts", 0)

    def get_recoverable(self):
        if self.record["state"] in bot.LiveJobStore.RECOVERABLE_STATES:
            return [dict(self.record)]
        return []

    def get_pending_uploads(self):
        if self.record["state"] == "upload_pending":
            return [dict(self.record)]
        return []

    def get_job(self, job_id):
        return dict(self.record) if self.record.get("job_id") == job_id else None

    def set_state(self, job_id, state, *, media_path=None, error=None):
        self.record["state"] = state
        if media_path is not None:
            self.record["media_path"] = str(media_path)
        if error is not None:
            self.record["last_error"] = error

    def claim_upload(self, job_id, media_path):
        if self.record["state"] != "upload_pending":
            return False
        self.record["state"] = "uploading"
        self.record["media_path"] = str(media_path)
        self.record["last_error"] = None
        self.record["upload_attempts"] += 1
        return True


class ManualRecordingRecoveryTests(unittest.IsolatedAsyncioTestCase):
    async def test_owner_can_recover_failed_mp4_only_once_and_cleanup_after_delivery(self):
        with tempfile.TemporaryDirectory() as temp:
            folder = Path(temp) / "utd-live-fixture"
            folder.mkdir()
            video = folder / "recovered.mp4"
            video.write_bytes(b"test video")
            store = bot.LiveJobStore(Path(temp) / "jobs.sqlite3")
            owner = 123456789
            store.create_job(job_id="test", chat_id=owner, user_id=owner,
                             source_url="https://example.invalid/live", title="Fixture", quality="480p",
                             output_dir=folder, log_path=folder / "live.log")
            store.set_state("test", "failed")
            status = SimpleNamespace(edit_text=AsyncMock())
            query = SimpleNamespace(from_user=SimpleNamespace(id=owner),
                       message=SimpleNamespace(chat=SimpleNamespace(id=owner, type="private"),
                                               reply_text=AsyncMock(return_value=status)),
                       answer=AsyncMock())
            context = SimpleNamespace(application=SimpleNamespace(bot_data={}))
            with (patch.object(bot, "settings", SimpleNamespace(temp_root=temp, max_file_size_mb=2000)),
                  patch.object(bot, "live_job_store", store),
                  patch.object(bot, "manual_recovery_lock", asyncio.Lock()),
                  patch.object(bot, "live_semaphore", asyncio.Semaphore(3)),
                  patch.object(bot.downloader, "validate_recorded_video", new=AsyncMock(return_value=120)),
                  patch.object(bot, "send_result", new=AsyncMock(return_value=True)) as send):
                self.assertFalse(store.claim_failed_recovery("test", owner + 1))
                self.assertEqual(store.get_failed_for_owner(owner + 1), [])
                self.assertEqual(len(store.get_failed_for_owner(owner)), 1)
                await bot.recover_failed_recording(query, context, "test")
                await bot.recover_failed_recording(query, context, "test")
                send.assert_awaited_once()
                self.assertEqual(store.get_job("test")["state"], "completed")
                self.assertFalse(folder.exists())

    async def test_invalid_file_stays_failed_and_is_not_uploaded(self):
        with tempfile.TemporaryDirectory() as temp:
            folder = Path(temp) / "utd-live-fixture"
            folder.mkdir()
            video = folder / "live.ts"
            video.write_bytes(b"invalid")
            store = bot.LiveJobStore(Path(temp) / "jobs.sqlite3")
            owner = 123456789
            store.create_job(job_id="test", chat_id=owner, user_id=owner,
                             source_url="https://example.invalid/live", title="Fixture", quality="480p",
                             output_dir=folder, log_path=folder / "live.log")
            store.set_state("test", "failed")
            status = SimpleNamespace(edit_text=AsyncMock())
            query = SimpleNamespace(from_user=SimpleNamespace(id=owner),
                       message=SimpleNamespace(chat=SimpleNamespace(id=owner, type="private"),
                                               reply_text=AsyncMock(return_value=status)),
                       answer=AsyncMock())
            context = SimpleNamespace(application=SimpleNamespace(bot_data={}))
            with (patch.object(bot, "settings", SimpleNamespace(temp_root=temp, max_file_size_mb=2000)),
                  patch.object(bot, "live_job_store", store),
                  patch.object(bot, "manual_recovery_lock", asyncio.Lock()),
                  patch.object(bot, "live_semaphore", asyncio.Semaphore(3)),
                  patch.object(bot.downloader, "validate_recorded_video", new=AsyncMock(side_effect=RuntimeError("invalid"))),
                  patch.object(bot, "send_result", new=AsyncMock()) as send):
                await bot.recover_failed_recording(query, context, "test")
                send.assert_not_awaited()
                self.assertEqual(store.get_job("test")["state"], "failed")
                self.assertTrue(video.exists())


class TransientStatusCleanupTests(unittest.IsolatedAsyncioTestCase):
    async def test_successful_upload_deletes_only_status_and_keeps_media(self):
        with tempfile.TemporaryDirectory() as temp:
            path = Path(temp) / "fixture.bin"
            path.write_bytes(b"fixture")
            result = bot.DownloadResult(path, "Fixture", "test", "https://example.invalid/file")
            status = SimpleNamespace(edit_text=AsyncMock(), delete=AsyncMock())
            message = SimpleNamespace(reply_document=AsyncMock(), delete=AsyncMock())
            update = SimpleNamespace(message=message)
            with (
                patch.object(bot, "is_video_file", new=AsyncMock(return_value=False)),
                patch.object(bot, "watch_transfer_stage", new=AsyncMock()),
                patch.object(bot, "settings", SimpleNamespace(max_file_size_mb=2000)),
            ):
                self.assertTrue(await bot.send_result(update, result, status))
                message.reply_document.assert_awaited_once()
                status.delete.assert_awaited_once()
                status.edit_text.assert_not_awaited()
                message.delete.assert_not_awaited()

                status.delete.reset_mock()
                self.assertTrue(await bot.send_result(update, result, status, keep_status=True))
                status.delete.assert_not_awaited()
                status.edit_text.assert_not_awaited()

                status.delete.side_effect = bot.TelegramError("Cannot delete")
                self.assertTrue(await bot.send_result(update, result, status))
                status.delete.assert_awaited_once()

    async def test_failed_upload_retains_status_for_error(self):
        with tempfile.TemporaryDirectory() as temp:
            path = Path(temp) / "fixture.bin"
            path.write_bytes(b"fixture")
            result = bot.DownloadResult(path, "Fixture", "test", "https://example.invalid/file")
            status = SimpleNamespace(edit_text=AsyncMock(), delete=AsyncMock())
            message = SimpleNamespace(reply_document=AsyncMock(side_effect=bot.TelegramError("Upload failed")))
            with (
                patch.object(bot, "is_video_file", new=AsyncMock(return_value=False)),
                patch.object(bot, "watch_transfer_stage", new=AsyncMock()),
                patch.object(bot, "settings", SimpleNamespace(max_file_size_mb=2000)),
            ):
                with self.assertRaises(bot.TelegramError):
                    await bot.send_result(SimpleNamespace(message=message), result, status)
            status.delete.assert_not_awaited()

    async def test_quality_prompt_removed_without_startup_message_or_later_reply_quote(self):
        owner = 123456789
        message = SimpleNamespace(delete=AsyncMock(), reply_text=AsyncMock(),
                                  reply_video=AsyncMock())
        query = SimpleNamespace(data="quality:fixture:480p", from_user=SimpleNamespace(id=owner),
                                message=message, answer=AsyncMock(), edit_message_text=AsyncMock(),
                                edit_message_reply_markup=AsyncMock())
        proxies = []

        async def fake_start(update, url, quality):
            proxies.append(update.message)
            message.delete.assert_not_awaited()
            self.assertEqual(quality, "480p")
            await update.message.reply_text("Real recording status")

        with (
            patch.object(bot, "pending_live", {"fixture": ("https://example.invalid/live", owner, time.monotonic())}),
            patch.object(bot, "starting_live_tasks", {}),
            patch.object(bot, "process_live_url", new=AsyncMock(side_effect=fake_start)),
        ):
            await bot.callback_handler(SimpleNamespace(callback_query=query), None)
        query.edit_message_text.assert_not_awaited()
        query.edit_message_reply_markup.assert_awaited_once_with(reply_markup=None)
        message.delete.assert_awaited_once()
        message.reply_text.assert_awaited_once_with("Real recording status", do_quote=False)
        await proxies[0].reply_video(video="fixture")
        message.reply_video.assert_awaited_once_with(video="fixture", do_quote=False)


class DashboardTests(unittest.IsolatedAsyncioTestCase):
    def test_menu_preserves_existing_routes(self):
        actions = {button.callback_data for row in bot.main_menu_keyboard().inline_keyboard for button in row}
        self.assertTrue({"menu:download", "menu:sites", "menu:schedule", "menu:schedules", "menu:usage", "menu:help", "menu:tasks", "menu:live", "menu:back", "menu:recover", "menu:queue", "menu:proxy"} <= actions)

    async def test_dashboard_counts_only_owner_and_unfinished_tasks(self):
        active = Mock()
        active.done.return_value = False
        finished = Mock()
        finished.done.return_value = True
        live = SimpleNamespace(process=SimpleNamespace(returncode=None))
        ended = SimpleNamespace(process=SimpleNamespace(returncode=0))
        context = SimpleNamespace(application=SimpleNamespace(bot_data={"recording_scheduler": SimpleNamespace(rows={"a": {"owner": 123456789}, "b": {"owner": 999}})}))
        with (
            patch.object(bot, "active_download_tasks", {123456789: {active, finished}, 999: {active}}),
            patch.object(bot, "starting_live_tasks", {}),
            patch.object(bot, "active_live_jobs", {"a": (live, 123456789), "b": (live, 999), "c": (ended, 123456789)}),
        ):
            self.assertEqual(bot.dashboard_counts(123456789, context), (1, 1, 0, 1))
            self.assertIn("Saved schedules: 1", bot.main_menu_text(123456789, context, True))
            self.assertNotIn("Your tasks", bot.main_menu_text(999, context, True))
            self.assertNotIn("Your tasks", bot.main_menu_text(123456789, context, False))
            message = SimpleNamespace(chat=SimpleNamespace(type="private"), reply_text=AsyncMock())
            update = SimpleNamespace(message=message, effective_user=SimpleNamespace(id=123456789))
            await bot.start(update, context)
            self.assertIn("Downloads (active / queued): 1", message.reply_text.await_args.args[0])

    async def test_tasks_callback_rejects_other_users(self):
        query = SimpleNamespace(data="menu:tasks", from_user=SimpleNamespace(id=999),
                                message=SimpleNamespace(chat=SimpleNamespace(type="private")),
                                answer=AsyncMock(), edit_message_text=AsyncMock())
        await bot.menu_callback_handler(SimpleNamespace(callback_query=query), None)
        query.answer.assert_awaited_once()
        query.edit_message_text.assert_not_awaited()


class ProxyMenuTests(unittest.IsolatedAsyncioTestCase):
    async def test_add_and_confirm_remove_from_private_menu(self):
        with tempfile.TemporaryDirectory() as temp:
            store = bot.ProxyDomainStore(Path(temp) / "proxy_domains.json")
            owner = SimpleNamespace(id=123456789)
            message = SimpleNamespace(chat=SimpleNamespace(type="private"),
                                      reply_text=AsyncMock(return_value=SimpleNamespace(message_id=42)))
            query = SimpleNamespace(data="px:add", from_user=owner, message=message,
                                    answer=AsyncMock(), edit_message_text=AsyncMock())
            context = SimpleNamespace(user_data={})
            with patch.object(bot, "proxy_domain_store", store), patch.object(bot.downloader, "proxy_domains", ()):
                await bot.proxy_callback(SimpleNamespace(callback_query=query), context)
                self.assertEqual(context.user_data["proxy_add_prompt"][0], 42)
                reply = SimpleNamespace(text="https://www.example.com/video",
                                        chat=SimpleNamespace(type="private"),
                                        reply_to_message=SimpleNamespace(message_id=42),
                                        reply_text=AsyncMock())
                consumed = await bot.handle_proxy_add_reply(
                    SimpleNamespace(message=reply), context
                )
                self.assertTrue(consumed)
                self.assertEqual(store.domains, ("www.example.com",))
                self.assertEqual(bot.downloader.proxy_domains, store.domains)
                self.assertIn("www.example.com", reply.reply_text.await_args.args[0])
                key = bot.proxy_domain_key("www.example.com")
                query.data = f"px:remove:{key}"
                await bot.proxy_callback(SimpleNamespace(callback_query=query), context)
                self.assertIn("Remove www.example.com", query.edit_message_text.await_args.args[0])
                self.assertEqual(store.domains, ("www.example.com",))
                query.data = f"px:confirm:{key}"
                await bot.proxy_callback(SimpleNamespace(callback_query=query), context)
                self.assertEqual(store.domains, ())
                self.assertEqual(bot.downloader.proxy_domains, ())
                self.assertEqual(bot.ProxyDomainStore(store.path).domains, ())

    async def test_unauthorized_and_stale_buttons_cannot_change_domains(self):
        with tempfile.TemporaryDirectory() as temp:
            store = bot.ProxyDomainStore(Path(temp) / "proxy_domains.json")
            store.change("add", "example.com")
            query = SimpleNamespace(data=f"px:confirm:{bot.proxy_domain_key('example.com')}",
                                    from_user=SimpleNamespace(id=999),
                                    message=SimpleNamespace(chat=SimpleNamespace(type="private")),
                                    answer=AsyncMock(), edit_message_text=AsyncMock())
            with patch.object(bot, "proxy_domain_store", store):
                await bot.proxy_callback(SimpleNamespace(callback_query=query),
                                         SimpleNamespace(user_data={}))
                self.assertEqual(store.domains, ("example.com",))
                query.from_user.id = 123456789
                query.data = "px:confirm:stale"
                await bot.proxy_callback(SimpleNamespace(callback_query=query),
                                         SimpleNamespace(user_data={}))
                self.assertEqual(store.domains, ("example.com",))
                query.edit_message_text.assert_not_awaited()

    async def test_add_only_consumes_matching_prompt_reply(self):
        message = SimpleNamespace(text="https://example.com/video",
                                  chat=SimpleNamespace(type="private"),
                                  reply_to_message=SimpleNamespace(message_id=15),
                                  reply_text=AsyncMock())
        context = SimpleNamespace(user_data={"proxy_add_prompt": (42, time.monotonic())})
        self.assertFalse(await bot.handle_proxy_add_reply(SimpleNamespace(message=message), context))
        self.assertIn("proxy_add_prompt", context.user_data)
        message.reply_text.assert_not_awaited()


class ScheduleListTests(unittest.IsolatedAsyncioTestCase):
    async def test_existing_schedule_displays_creator_from_saved_url(self):
        scheduler = SimpleNamespace(rows={
            "023f21c639": {"owner": 123456789, "url": "https://stripchat.com/example_creator",
                           "state": "waiting", "delay": 900, "duration": 900, "quality": "480p", "expires": 1797264000},
            "other": {"owner": 999, "url": "https://chaturbate.com/other_creator/",
                      "state": "waiting", "delay": 0, "duration": 60, "quality": "720p"},
        })
        context = SimpleNamespace(application=SimpleNamespace(bot_data={"recording_scheduler": scheduler}))
        message = SimpleNamespace(chat=SimpleNamespace(type="private"), reply_text=AsyncMock())
        update = SimpleNamespace(message=message, effective_user=SimpleNamespace(id=123456789))
        await bot.schedules_command(update, context)
        output = message.reply_text.await_args_list[0].args[0]
        keyboard = message.reply_text.await_args_list[0].kwargs["reply_markup"]
        self.assertEqual(message.reply_text.await_count, 1)
        self.assertEqual([button.callback_data for button in keyboard.inline_keyboard[0]], ["sm:023f21c639:refresh", "sm:023f21c639:extend"])
        self.assertIn("@example_creator (stripchat.com)", output)
        detail, detail_keyboard = bot.schedule_manage_view(scheduler, "023f21c639", scheduler.rows["023f21c639"])
        self.assertIn("023f21c639", detail)
        self.assertEqual([button.callback_data for button in detail_keyboard.inline_keyboard[0]], ["sm:023f21c639:edit", "sm:023f21c639:cancel"])
        self.assertIn("sm:list:home", [button.callback_data for row in detail_keyboard.inline_keyboard for button in row])
        self.assertIn("Expires 14 Dec, 9:30 PM IST", output)
        self.assertIn("Expires 14 Dec, 9:30 PM IST", detail)
        self.assertIn("sm:023f21c639:extend", [button.callback_data for row in detail_keyboard.inline_keyboard for button in row])
        self.assertIn("Duration: 15 min", output)
        self.assertNotIn("other_creator", output)

    async def test_extend_schedule_callback_refreshes_expiry_and_preserves_progress(self):
        owner = 123456789
        row = {"owner": owner, "url": "https://example.com/live",
               "state": "waiting", "delay": 0, "duration": 43200, "quality": "480p",
               "expires": 1797264000, "recorded_seconds": 15744}
        def extend(owner_id, key):
            row["expires"] += 7 * 86400
            return row["expires"]
        scheduler = SimpleNamespace(rows={"fixture": row}, extend_expiry=Mock(side_effect=extend))
        context = SimpleNamespace(application=SimpleNamespace(bot_data={"recording_scheduler": scheduler}))
        query = SimpleNamespace(from_user=SimpleNamespace(id=owner),
                                message=SimpleNamespace(chat=SimpleNamespace(type="private")),
                                data="sm:fixture:extend", answer=AsyncMock(), edit_message_text=AsyncMock())
        await bot.schedule_manage_callback(SimpleNamespace(callback_query=query), context)
        scheduler.extend_expiry.assert_called_once_with(owner, "fixture")
        text = query.edit_message_text.await_args.args[0]
        self.assertIn("Expires 21 Dec, 9:30 PM IST", text)
        self.assertIn("Saved: 262.4 min | Recording left: 457.6 min", text)
        self.assertEqual(row["recorded_seconds"], 15744)

    async def test_unschedule_without_id_uses_owner_only_selection_and_confirmation(self):
        owner = 123456789
        row = {"owner": owner, "url": "https://stripchat.com/example_creator",
               "state": "waiting", "delay": 300, "duration": 3000, "quality": "480p"}
        scheduler = SimpleNamespace(rows={"abc": row, "other": dict(row, owner=999)},
                                    cancel=AsyncMock(return_value=True))
        context = SimpleNamespace(args=[], application=SimpleNamespace(
            bot_data={"recording_scheduler": scheduler}))
        user = SimpleNamespace(id=owner)
        message = SimpleNamespace(chat=SimpleNamespace(type="private"),
                                  reply_text=AsyncMock(), delete=AsyncMock())
        update = SimpleNamespace(message=message, effective_user=user)
        await bot.unschedule_command(update, context)
        text = message.reply_text.await_args.args[0]
        keyboard = message.reply_text.await_args.kwargs["reply_markup"]
        self.assertIn("@example_creator", text)
        actions = [button.callback_data for group in keyboard.inline_keyboard for button in group]
        self.assertIn("sm:abc:cancelpick", actions)
        self.assertNotIn("sm:other:cancelpick", actions)
        message.delete.assert_awaited_once()
        scheduler.cancel.assert_not_awaited()

        query = SimpleNamespace(from_user=user, message=message, data="sm:abc:cancelpick",
                                answer=AsyncMock(), edit_message_text=AsyncMock())
        callback = SimpleNamespace(callback_query=query)
        await bot.schedule_manage_callback(callback, context)
        self.assertIn("@example_creator", query.edit_message_text.await_args.args[0])
        actions = [button.callback_data for group in query.edit_message_text.await_args.kwargs["reply_markup"].inline_keyboard for button in group]
        self.assertEqual(actions, ["sm:abc:confirmcancel", "sm:list:cancel"])
        scheduler.cancel.assert_not_awaited()

        query.data = "sm:other:confirmcancel"
        await bot.schedule_manage_callback(callback, context)
        scheduler.cancel.assert_not_awaited()
        query.data = "sm:abc:confirmcancel"
        await bot.schedule_manage_callback(callback, context)
        scheduler.cancel.assert_awaited_once_with(owner, "abc")
        self.assertIn("Schedule cancelled.", query.edit_message_text.await_args.args[0])

    async def test_unschedule_empty_list_and_direct_id_compatibility(self):
        owner = 123456789
        scheduler = SimpleNamespace(rows={}, cancel=AsyncMock(return_value=True))
        context = SimpleNamespace(args=[], application=SimpleNamespace(
            bot_data={"recording_scheduler": scheduler}))
        message = SimpleNamespace(chat=SimpleNamespace(type="private"),
                                  reply_text=AsyncMock(), delete=AsyncMock())
        update = SimpleNamespace(message=message, effective_user=SimpleNamespace(id=owner))
        await bot.unschedule_command(update, context)
        self.assertIn("No active recording schedules.", message.reply_text.await_args.args[0])
        scheduler.cancel.assert_not_awaited()
        scheduler.rows["abc"] = {"owner": owner, "url": "https://stripchat.com/example_creator"}
        context.args = ["abc"]
        await bot.unschedule_command(update, context)
        scheduler.cancel.assert_awaited_once_with(owner, "abc")
        self.assertIn("schedule cancelled.", message.reply_text.await_args.args[0])

    async def test_unschedule_active_recording_warns_before_stop(self):
        owner = 123456789
        scheduler = SimpleNamespace(rows={"abc": {"owner": owner, "state": "recording",
                                    "url": "https://example.invalid/live"}}, cancel=AsyncMock(return_value=True))
        context = SimpleNamespace(application=SimpleNamespace(bot_data={"recording_scheduler": scheduler}))
        query = SimpleNamespace(from_user=SimpleNamespace(id=owner),
                                message=SimpleNamespace(chat=SimpleNamespace(type="private")),
                                data="sm:abc:cancelpick", answer=AsyncMock(), edit_message_text=AsyncMock())
        callback = SimpleNamespace(callback_query=query)
        await bot.schedule_manage_callback(callback, context)
        self.assertIn("Stop recording and upload usable media?", query.edit_message_text.await_args.args[0])
        scheduler.cancel.assert_not_awaited()
        query.data = "sm:abc:confirmcancel"
        await bot.schedule_manage_callback(callback, context)
        scheduler.cancel.assert_awaited_once_with(owner, "abc")
        self.assertIn("normal finalization and upload follows", query.edit_message_text.await_args.args[0])

    def test_countdown_and_resume_status_are_distinct(self):
        row = {"owner": 123456789, "url": "https://example.invalid/live",
               "state": "waiting", "delay": 600, "duration": 2400, "quality": "480p", "expires": 1797264000}
        scheduler = SimpleNamespace(rows={"fixture": row}, online_since={}, started_at={}, finalizing=set())
        text, _ = bot.schedule_list_view(scheduler, 123456789)
        self.assertIn("Waiting — public stream unavailable or unverified", text)
        scheduler.online_since["fixture"] = 1000
        with patch.object(bot.time, "time", return_value=1247):
            text, _ = bot.schedule_list_view(scheduler, 123456789)
            detail, _ = bot.schedule_manage_view(scheduler, "fixture", row)
        self.assertIn("Online — recording starts in 5m 53s", text)
        self.assertIn("Online — recording starts in 5m 53s", detail)
        row.update(recorded_seconds=900, resume_public=True)
        scheduler.online_since.clear()
        text, _ = bot.schedule_list_view(scheduler, 123456789)
        self.assertIn("Waiting to resume", text)
        self.assertIn("Saved: 15.0 min · Recording left: 25.0 min", text)
        scheduler.last_check = {"fixture": (0, "Stripchat camera lookup failed with HTTP 418")}
        text, _ = bot.schedule_list_view(scheduler, 123456789)
        self.assertIn("Waiting to resume — Stripchat camera lookup failed with HTTP 418", text)
        self.assertIn("Last checked: 01 Jan 05:30:00 IST", text)
        self.assertNotIn("· checked ", text)
        scheduler.last_check["fixture"] = (0, "public session reported, stream metadata unavailable")
        for view in (bot.schedule_list_view(scheduler, 123456789),
                     bot.schedule_manage_view(scheduler, "fixture", row),
                     bot.schedule_cancel_view(scheduler, 123456789)):
            output, _ = view
            self.assertIn("waiting for verified stream metadata", output)
            self.assertEqual(output.count("Last checked:"), 1)
            self.assertNotIn("· checked ", output)
        self.assertNotIn("Start now", [b.text for buttons in bot.schedule_manage_view(
            scheduler, "fixture", row)[1].inline_keyboard for b in buttons])

    def test_creator_label_parses_supported_hosts(self):
        self.assertEqual(bot.schedule_creator_label("https://chaturbate.com/example_name/?ref=x"),
                         "@example_name (chaturbate.com)")
        self.assertEqual(bot.schedule_creator_label("https://example.org/example_name"), "Unknown creator")
        self.assertEqual(bot.schedule_creator_label("https://stripchat.com/"), "Unknown creator")


class ScheduleFormTests(unittest.IsolatedAsyncioTestCase):
    async def test_custom_delay_duration_and_confirmation(self):
        scheduler = Mock()
        scheduler.add.return_value = "schedule123"
        context = SimpleNamespace(args=[], application=SimpleNamespace(
            bot_data={"recording_scheduler": scheduler}))
        user = SimpleNamespace(id=123456789)
        chat = SimpleNamespace(id=123456789, type="private")
        prompt_ids = iter(range(100, 120))
        sent_messages = []

        async def reply_text(*args, **kwargs):
            sent = SimpleNamespace(message_id=next(prompt_ids), delete=AsyncMock())
            sent_messages.append(sent)
            return sent

        message = SimpleNamespace(chat=chat, reply_text=AsyncMock(side_effect=reply_text), delete=AsyncMock())
        update = SimpleNamespace(message=message, effective_user=user)
        with (
            patch.object(bot.downloader, "is_live_url", return_value=True),
            patch.object(bot, "validate_public_http_url", new=AsyncMock()),
        ):
            await bot.schedule_command(update, context)
            drafts = context.application.bot_data["schedule_drafts"]
            draft = drafts[(user.id, chat.id)]

            async def reply(value):
                message.text = value
                message.reply_to_message = SimpleNamespace(message_id=draft["prompt_id"])
                return await bot.handle_schedule_draft_text(update, context)

            self.assertTrue(await reply("https://example.com/live"))
            self.assertTrue(await reply("-1"))
            self.assertEqual(draft["stage"], "delay")
            self.assertTrue(await reply("0"))
            self.assertTrue(await reply("0"))
            self.assertEqual(draft["stage"], "duration")
            self.assertTrue(await reply("37"))
            self.assertTrue(await reply("720"))
            self.assertIn("Step 5/5", message.reply_text.await_args.args[0])
            self.assertIn("Quality: 720p", message.reply_text.await_args.args[0])
            self.assertIn("initial schedule lifetime: 7 days", message.reply_text.await_args.args[0])
            scheduler.add.assert_not_called()
            self.assertTrue(await reply("CONFIRM"))
            scheduler.add.assert_called_once()
            owner, chat_id, spec = scheduler.add.call_args.args
            self.assertEqual((owner, chat_id), (user.id, chat.id))
            self.assertEqual(spec["delay"], 0)
            self.assertEqual(spec["duration"], 37 * 60)
            self.assertEqual(spec["quality"], "720p")
            self.assertNotIn((owner, chat_id), drafts)
            self.assertFalse(await bot.handle_schedule_draft_text(update, context))
            scheduler.add.assert_called_once()


    async def test_cleanup_failure_does_not_interrupt_next_prompt(self):
        previous = SimpleNamespace(delete=AsyncMock(side_effect=bot.TelegramError("Cannot delete")))
        sent = SimpleNamespace(message_id=123, delete=AsyncMock())
        reply = SimpleNamespace(reply_text=AsyncMock(return_value=sent),
                                delete=AsyncMock(side_effect=bot.TelegramError("Cannot delete")))
        draft = {"prompt_message": previous, "stage": "busy"}
        await bot._schedule_prompt(reply, draft, "duration", "Next step", consumed=True)
        self.assertEqual(draft["prompt_id"], 123)
        self.assertEqual(draft["stage"], "duration")
        previous.delete.assert_awaited_once()
        reply.delete.assert_awaited_once()
        sent.delete.assert_not_awaited()

    def test_numeric_quality_aliases(self):
        for raw, expected in [("480", "480p"), ("720", "720p"), ("1080", "1080p"),
                              ("480P", "480p"), ("original", "original")]:
            self.assertEqual(bot._normalize_schedule_quality(raw), expected)


class BackgroundTaskLifecycleTests(unittest.IsolatedAsyncioTestCase):
    async def test_post_init_schedules_recovery_and_retry_without_blocking_polling(self):
        application = SimpleNamespace(
            bot_data={}, create_task=Mock(),
            bot=SimpleNamespace(set_my_commands=AsyncMock()),
        )
        recovery_started = asyncio.Event()
        wait_for_shutdown = asyncio.Event()

        async def blocked_recovery(current_application):
            self.assertIs(current_application, application)
            recovery_started.set()
            await wait_for_shutdown.wait()

        with (
            patch.object(bot, "prune_expired_failed_jobs", return_value=0),
            patch.object(
                bot,
                "recover_live_jobs",
                new=AsyncMock(side_effect=blocked_recovery),
            ) as recover,
        ):
            await bot.post_init(application)
            recovery_task = application.bot_data[bot.RECOVERY_TASK_KEY]
            retry_task = application.bot_data[bot.RETRY_TASK_KEY]
            await asyncio.wait_for(recovery_started.wait(), timeout=1)

            self.assertIsInstance(recovery_task, asyncio.Task)
            self.assertFalse(recovery_task.done())
            self.assertIsInstance(retry_task, asyncio.Task)
            recover.assert_awaited_once_with(application)
            application.create_task.assert_not_called()
            commands = application.bot.set_my_commands.await_args.args[0]
            self.assertEqual([command.command for command in commands], ["start", "help", "stop", "proxy", "schedule", "schedules", "history", "unschedule", "cancelschedule"])

            await bot.stop_background_tasks(application)

        self.assertTrue(recovery_task.cancelled())
        self.assertTrue(retry_task.cancelled())

    async def test_shutdown_cancels_and_awaits_retry_and_live_tasks(self):
        application = SimpleNamespace(bot_data={})
        retry_cleaned = asyncio.Event()
        live_cleaned = asyncio.Event()
        retry_started = asyncio.Event()
        live_started = asyncio.Event()
        wait_forever = asyncio.Event()

        async def worker(cleaned, started):
            try:
                started.set()
                await wait_forever.wait()
            finally:
                cleaned.set()

        retry_task = asyncio.create_task(worker(retry_cleaned, retry_started))
        live_task = asyncio.create_task(worker(live_cleaned, live_started))
        application.bot_data[bot.RETRY_TASK_KEY] = retry_task
        await asyncio.gather(retry_started.wait(), live_started.wait())

        with patch.dict(bot.live_tasks, {"job-1": live_task}, clear=True):
            await bot.stop_background_tasks(application)
            self.assertTrue(retry_task.cancelled())
            self.assertTrue(live_task.cancelled())
            self.assertTrue(retry_cleaned.is_set())
            self.assertTrue(live_cleaned.is_set())
            self.assertEqual(bot.live_tasks, {})

        # post_shutdown may run after post_stop; cleanup must be idempotent.
        await bot.stop_background_tasks(application)

    async def test_shutdown_cancels_live_job_and_stops_its_ffmpeg_process(self):
        application = SimpleNamespace(bot_data={})
        process = SimpleNamespace(returncode=None)
        job = bot.LiveJob(
            job_id="job-shutdown",
            process=process,
            output_dir=Path(_TEST_ROOT.name) / "job-shutdown",
            source_url="https://example.invalid/live",
            title="Shutdown test",
            log_path=Path(_TEST_ROOT.name) / "job-shutdown" / "live.log",
            quality="720p",
        )
        never_finishes = asyncio.Event()
        status = SimpleNamespace(edit_text=AsyncMock())
        update = SimpleNamespace()
        stop_calls = AsyncMock(side_effect=lambda current: setattr(current.process, "returncode", 0))

        async def wait_for_recording(*args, **kwargs):
            await never_finishes.wait()

        await bot.live_semaphore.acquire()
        with (
            patch.object(bot.downloader, "monitor_live_recording", new=wait_for_recording),
            patch.object(bot.downloader, "stop_live_recording", new=stop_calls),
            patch.object(bot, "active_live_jobs", {job.job_id: (job, 123456789)}),
            patch.dict(bot.live_tasks, {}, clear=True),
        ):
            task = asyncio.create_task(bot.finish_live_job(job, update, status))
            bot.live_tasks[job.job_id] = task
            await asyncio.sleep(0)
            await bot.stop_background_tasks(application)

            stop_calls.assert_awaited_once_with(job)
            self.assertEqual(process.returncode, 0)
            self.assertTrue(task.cancelled())
            self.assertNotIn(job.job_id, bot.active_live_jobs)



    async def test_retry_worker_requeues_failed_upload_and_keeps_running(self):
        application = SimpleNamespace(bot_data={})
        record = {
            "job_id": "job-retry",
            "chat_id": 12345,
            "media_path": "/tmp/retry.mp4",
            "state": "upload_pending",
            "upload_attempts": 0,
        }
        store = _MemoryStore(record)

        async def fail_after_claim(current_application, current_record):
            store.claim_upload(record["job_id"], record["media_path"])
            raise RuntimeError("simulated Telegram outage")

        sleep = AsyncMock(side_effect=[None, asyncio.CancelledError()])

        with (
            patch.object(bot, "live_job_store", store),
            patch.object(bot, "_deliver_stored_live_job", new=AsyncMock(side_effect=fail_after_claim)),
            patch.object(bot.asyncio, "sleep", new=sleep),
        ):
            with self.assertRaises(asyncio.CancelledError):
                await bot.retry_pending_live_uploads(application)

        self.assertEqual(store.record["state"], "upload_pending")
        self.assertEqual(store.record["upload_attempts"], 1)
        self.assertEqual(store.record["media_path"], record["media_path"])
        self.assertEqual(store.record["last_error"], "simulated Telegram outage")
        self.assertEqual(sleep.await_count, 2)

    async def test_retry_worker_marks_job_failed_after_fifth_upload_attempt(self):
        with tempfile.TemporaryDirectory() as temp_dir:
            media = Path(temp_dir) / "recording.mp4"
            media.write_bytes(b"recording")
            record = {
                "job_id": "job-retry-limit",
                "chat_id": 12345,
                "media_path": str(media),
                "state": "upload_pending",
                "upload_attempts": bot.MAX_LIVE_UPLOAD_ATTEMPTS - 1,
            }
            store = _MemoryStore(record)
            application = SimpleNamespace(bot=SimpleNamespace(send_message=AsyncMock()))

            async def fail_after_claim(current_application, current_record):
                store.claim_upload(record["job_id"], media)
                raise RuntimeError("Telegram permanently rejected the file")

            sleep = AsyncMock(side_effect=[None, asyncio.CancelledError()])

            with (
                patch.object(bot, "live_job_store", store),
                patch.object(bot, "_deliver_stored_live_job", new=AsyncMock(side_effect=fail_after_claim)),
                patch.object(bot.asyncio, "sleep", new=sleep),
            ):
                with self.assertRaises(asyncio.CancelledError):
                    await bot.retry_pending_live_uploads(application)

            self.assertEqual(store.record["state"], "failed")
            self.assertEqual(store.record["upload_attempts"], bot.MAX_LIVE_UPLOAD_ATTEMPTS)
            self.assertTrue(media.exists())
            application.bot.send_message.assert_awaited_once()
            self.assertIn("5 attempts", application.bot.send_message.await_args.kwargs["text"])

    async def test_startup_does_not_retry_a_job_that_exhausted_its_upload_attempts(self):
        with tempfile.TemporaryDirectory() as temp_dir:
            output_dir = Path(temp_dir) / "job"
            output_dir.mkdir()
            media = output_dir / "recording.mp4"
            media.write_bytes(b"recording")
            record = {
                "job_id": "job-already-exhausted",
                "chat_id": 12345,
                "user_id": 123456789,
                "source_url": "https://example.invalid/live",
                "title": "Recovery test",
                "quality": "original",
                "output_dir": str(output_dir),
                "log_path": str(output_dir / "live.log"),
                "media_path": str(media),
                "state": "uploading",
                "upload_attempts": bot.MAX_LIVE_UPLOAD_ATTEMPTS,
            }
            store = _MemoryStore(record)
            application = SimpleNamespace(
                bot=SimpleNamespace(send_message=AsyncMock(), send_video=AsyncMock())
            )

            with patch.object(bot, "live_job_store", store):
                await bot._deliver_stored_live_job(application, store.record)

            self.assertEqual(store.record["state"], "failed")
            self.assertTrue(media.exists())
            application.bot.send_video.assert_not_awaited()
            application.bot.send_message.assert_awaited_once()


class LiveRecordingStatusTests(unittest.IsolatedAsyncioTestCase):
    def _job(self):
        return bot.LiveJob(
            job_id="job-status",
            process=SimpleNamespace(returncode=None),
            output_dir=Path(_TEST_ROOT.name) / "job-status",
            source_url="https://example.invalid/live",
            title="Status test",
            log_path=Path(_TEST_ROOT.name) / "job-status" / "live.log",
            quality="720p",
        )

    def test_status_includes_ist_timestamp_and_elapsed_minutes(self):
        job = self._job()
        started_at = datetime(2026, 11, 4, 19, 15, 30, tzinfo=ZoneInfo("Asia/Kolkata"))

        message = bot.live_recording_status_text(
            job, started_at, 100.0, now_monotonic=235.0
        )

        self.assertIn("04 Nov 2026, 07:15:30 PM IST", message)
        self.assertIn("Live recording in progress</b>\n\n", message)
        self.assertIn("00:02:15 (2 min 15 sec)", message)
        self.assertIn("720p", message)

    def test_elapsed_duration_formats_hours_and_zero(self):
        self.assertEqual(bot.format_live_elapsed(0), "00:00:00 (0 sec)")
        self.assertEqual(bot.format_live_elapsed(3661), "01:01:01 (1 hr 1 min 1 sec)")

    async def test_status_refreshes_periodically_and_stops_when_requested(self):
        job = self._job()
        status = SimpleNamespace(edit_text=AsyncMock())
        stop_event = asyncio.Event()
        started_at = datetime(2026, 11, 4, 19, 15, 30, tzinfo=ZoneInfo("Asia/Kolkata"))

        # A separate test must not inherit another test's process-wide throttle.
        # Production rate limiting is exercised by test_telegram_progress and
        # the shared-cooldown integration test.
        with patch.object(bot, "progress_edit_limiter", bot.ProgressEditLimiter(min_interval=0)):
            task = asyncio.create_task(
                bot.update_live_recording_status(
                    job, status, started_at, time.monotonic(), stop_event, interval=0.01
                )
            )
            try:
                for _ in range(50):
                    if status.edit_text.await_count >= 2:
                        break
                    await asyncio.sleep(0.01)
                self.assertGreaterEqual(status.edit_text.await_count, 2)
            finally:
                stop_event.set()
                await asyncio.wait_for(task, timeout=1)
            edits_at_stop = status.edit_text.await_count
            await asyncio.sleep(0.03)
            self.assertEqual(status.edit_text.await_count, edits_at_stop)

        self.assertGreaterEqual(status.edit_text.await_count, 1)
        message = status.edit_text.await_args.args[0]
        self.assertIn("Duration:", message)
        self.assertEqual(
            status.edit_text.await_args.kwargs["reply_markup"].inline_keyboard[0][0].callback_data,
            "stop:job-status",
        )


class LiveRecoveryTests(unittest.IsolatedAsyncioTestCase):
    def _record(self, output_dir: Path, *, state: str, media_path=None) -> dict:
        return {
            "job_id": "job-recovery-test",
            "chat_id": 12345,
            "user_id": 123456789,
            "source_url": "https://example.invalid/live",
            "title": "Recovery test",
            "quality": "720p",
            "output_dir": str(output_dir),
            "log_path": str(output_dir / "live.log"),
            "media_path": str(media_path) if media_path else None,
            "state": state,
            "upload_attempts": 0,
        }

    async def test_recovery_rejects_ts_shorter_than_normal_recording_minimum(self):
        with tempfile.TemporaryDirectory() as temp_dir:
            output_dir = Path(temp_dir) / "job"
            output_dir.mkdir()
            source = output_dir / "live.ts"
            source.write_bytes(b"partial transport stream")
            store = _MemoryStore(self._record(output_dir, state="recording"))
            application = SimpleNamespace(bot=SimpleNamespace(send_message=AsyncMock()))

            with (
                patch.object(bot, "live_job_store", store),
                patch.object(bot.downloader, "_probe_media_duration", new=AsyncMock(return_value=3.0)),
                patch.object(bot.downloader, "finalize_live_recording", new=AsyncMock()) as finalize,
            ):
                await bot._deliver_stored_live_job(application, store.record)

            self.assertEqual(store.record["state"], "failed")
            finalize.assert_not_awaited()
            application.bot.send_message.assert_awaited_once()
            self.assertTrue(source.exists())

    async def test_startup_recovery_reclaims_stale_uploading_job_after_restart(self):
        with tempfile.TemporaryDirectory() as temp_dir:
            output_dir = Path(temp_dir) / "job"
            output_dir.mkdir()
            media = output_dir / "recording.mp4"
            media.write_bytes(b"valid-enough-fixture")
            store = _MemoryStore(self._record(output_dir, state="uploading", media_path=media))
            application = SimpleNamespace(bot=SimpleNamespace(send_video=AsyncMock()))

            with (
                patch.object(bot, "live_job_store", store),
                patch.object(bot, "settings", SimpleNamespace(max_file_size_mb=50)),
                patch.object(bot, "is_video_file", new=AsyncMock(return_value=True)),
            ):
                await bot._deliver_stored_live_job(application, store.record)

            self.assertEqual(store.record["state"], "completed")
            application.bot.send_video.assert_awaited_once()
            self.assertFalse(output_dir.exists())

    async def test_recovery_finalizes_a_valid_finalizing_job_before_upload(self):
        with tempfile.TemporaryDirectory() as temp_dir:
            output_dir = Path(temp_dir) / "job"
            output_dir.mkdir()
            source = output_dir / "live.ts"
            source.write_bytes(b"valid-enough-transport-stream")
            media = output_dir / "recording-job-recovery-test.mp4"
            store = _MemoryStore(self._record(output_dir, state="finalizing"))
            application = SimpleNamespace(bot=SimpleNamespace(send_video=AsyncMock()))
            finalized = bot.DownloadResult(media, "Recovery test", "FFmpeg", store.record["source_url"])

            async def finalize_recovered(source_path, recovery_job):
                media.write_bytes(b"recovered-mp4-fixture")
                return finalized

            with (
                patch.object(bot, "live_job_store", store),
                patch.object(bot, "settings", SimpleNamespace(max_file_size_mb=50)),
                patch.object(bot.downloader, "_probe_media_duration", new=AsyncMock(return_value=30.0)),
                patch.object(bot.downloader, "finalize_live_recording", new=AsyncMock(side_effect=finalize_recovered)) as finalize,
                patch.object(bot, "is_video_file", new=AsyncMock(return_value=True)),
            ):
                await bot._deliver_stored_live_job(application, store.record)

            finalize.assert_awaited_once()
            self.assertEqual(store.record["state"], "completed")
            application.bot.send_video.assert_awaited_once()
            self.assertFalse(output_dir.exists())

    async def test_failed_recovered_upload_returns_to_upload_pending_and_keeps_media(self):
        with tempfile.TemporaryDirectory() as temp_dir:
            output_dir = Path(temp_dir) / "job"
            output_dir.mkdir()
            media = output_dir / "recording.mp4"
            media.write_bytes(b"valid-enough-fixture")
            store = _MemoryStore(self._record(output_dir, state="uploading", media_path=media))
            application = SimpleNamespace(
                bot=SimpleNamespace(send_video=AsyncMock(side_effect=RuntimeError("simulated network failure")))
            )

            with (
                patch.object(bot, "live_job_store", store),
                patch.object(bot, "settings", SimpleNamespace(max_file_size_mb=50)),
                patch.object(bot, "is_video_file", new=AsyncMock(return_value=True)),
            ):
                await bot.recover_live_jobs(application)

            self.assertEqual(store.record["state"], "upload_pending")
            self.assertTrue(media.exists())
            application.bot.send_video.assert_awaited_once()



class XProfileBotRoutingTests(unittest.IsolatedAsyncioTestCase):
    async def test_profile_url_sends_archives_without_using_single_result_delivery(self):
        with tempfile.TemporaryDirectory() as temp_dir:
            status = SimpleNamespace(edit_text=AsyncMock(), delete=AsyncMock())
            message = SimpleNamespace(
                reply_text=AsyncMock(return_value=status),
                chat=SimpleNamespace(send_action=AsyncMock()),
            )
            update = SimpleNamespace(message=message)

            async def fake_download_profile(url, output_dir, **kwargs):
                archive = output_dir / "x-profile-videos-part-001.zip"
                archive.write_bytes(b"zip archive fixture")
                return [archive], 1, 0

            test_settings = SimpleNamespace(
                temp_root=temp_dir,
                min_free_disk_mb=0,
                max_file_size_mb=50,
                download_timeout_seconds=60,
                x_cookies_file="",
                download_proxy_urls=(),
                download_proxy_domains=(),
            )

            with (
                patch.object(bot.downloader, "is_live_url", return_value=False),
                patch.object(bot, "settings", test_settings),
                patch.object(bot, "require_minimum_free_space"),
                patch.object(bot, "is_x_profile_url", return_value=True),
                patch.object(
                    bot,
                    "download_x_profile_video_archives",
                    new=AsyncMock(side_effect=fake_download_profile),
                ),
                patch.object(bot, "send_result", new=AsyncMock(return_value=True)) as send_result,
            ):
                await bot.process_url(update, "https://x.com/example_user")

            send_result.assert_awaited_once()
            self.assertEqual(send_result.await_args.args[1].title, "X profile videos — Part 1/1 (1 video(s) total)")
            status.delete.assert_not_awaited()
            self.assertTrue(any("X profile download complete" in call.args[0] for call in status.edit_text.await_args_list))


class StorageAdmissionTests(unittest.IsolatedAsyncioTestCase):
    async def test_low_storage_blocks_new_live_recording_before_start(self):
        message = SimpleNamespace(reply_text=AsyncMock())
        update = SimpleNamespace(
            message=message,
            effective_user=SimpleNamespace(id=123456789),
        )
        with (
            patch.object(
                bot,
                "require_minimum_free_space",
                side_effect=bot.StorageGuardError("Only 100 MB of storage is free."),
            ),
            patch.object(
                bot.downloader,
                "start_live_recording",
                new=AsyncMock(),
            ) as start_recording,
        ):
            await bot.process_live_url(
                update,
                "https://example.invalid/live",
                "720p",
            )

        message.reply_text.assert_awaited_once()
        self.assertIn("Only 100 MB", message.reply_text.await_args.args[0])
        start_recording.assert_not_awaited()

        # The storage rejection must release the live-recording slot.
        acquired = await asyncio.wait_for(bot.live_semaphore.acquire(), timeout=0.1)
        self.assertTrue(acquired)
        bot.live_semaphore.release()

    async def test_same_user_can_start_three_recordings_and_fourth_is_rejected(self):
        semaphore = asyncio.Semaphore(3)
        all_started = asyncio.Event()
        blocker = asyncio.Event()
        started = 0

        async def start_recording(*args):
            nonlocal started
            started += 1
            if started == 3:
                all_started.set()
            await blocker.wait()

        update = SimpleNamespace(
            effective_user=SimpleNamespace(id=123456789),
            message=SimpleNamespace(reply_text=AsyncMock()),
        )
        with (
            patch.object(bot, "live_semaphore", semaphore),
            patch.object(bot, "require_minimum_free_space"),
            patch.object(bot.downloader, "start_live_recording", side_effect=start_recording),
        ):
            tasks = [
                asyncio.create_task(bot.process_live_url(
                    update, f"https://example.invalid/live/{i}", "720p"
                ))
                for i in range(3)
            ]
            try:
                await asyncio.wait_for(all_started.wait(), timeout=2)
                await bot.process_live_url(update, "https://example.invalid/live/4", "720p")
                self.assertEqual(started, 3)
                self.assertIn("capacity is currently full", update.message.reply_text.await_args.args[0])
            finally:
                for task in tasks:
                    task.cancel()
                await asyncio.gather(*tasks, return_exceptions=True)
            for _ in range(3):
                self.assertTrue(await asyncio.wait_for(semaphore.acquire(), timeout=1))

    async def test_same_user_can_start_ten_recordings_and_eleventh_is_rejected(self):
        semaphore = asyncio.Semaphore(10)
        all_started = asyncio.Event()
        blocker = asyncio.Event()
        started = 0

        async def start_recording(*args):
            nonlocal started
            started += 1
            if started == 10:
                all_started.set()
            await blocker.wait()

        update = SimpleNamespace(
            effective_user=SimpleNamespace(id=123456789),
            message=SimpleNamespace(reply_text=AsyncMock()),
        )
        with (
            patch.object(bot, "live_semaphore", semaphore),
            patch.object(bot, "require_minimum_free_space"),
            patch.object(bot.downloader, "start_live_recording", side_effect=start_recording),
        ):
            tasks = [
                asyncio.create_task(bot.process_live_url(
                    update, f"https://example.invalid/live/{i}", "720p"
                ))
                for i in range(10)
            ]
            try:
                await asyncio.wait_for(all_started.wait(), timeout=2)
                await bot.process_live_url(update, "https://example.invalid/live/extra", "720p")
                self.assertEqual(started, 10)
                self.assertIn("capacity is currently full", update.message.reply_text.await_args.args[0])
            finally:
                for task in tasks:
                    task.cancel()
                await asyncio.gather(*tasks, return_exceptions=True)
            for _ in range(10):
                self.assertTrue(await asyncio.wait_for(semaphore.acquire(), timeout=1))

    async def test_low_storage_blocks_normal_download_before_processing(self):
        status = SimpleNamespace(edit_text=AsyncMock())
        message = SimpleNamespace(reply_text=AsyncMock(return_value=status))
        update = SimpleNamespace(message=message)

        with (
            patch.object(bot.downloader, "is_live_url", return_value=False),
            patch.object(
                bot,
                "require_minimum_free_space",
                side_effect=bot.StorageGuardError("Only 100 MB of storage is free."),
            ),
        ):
            await bot.process_url(update, "https://example.invalid/video.mp4")

        message.reply_text.assert_awaited_once()
        status.edit_text.assert_awaited_once()
        self.assertIn("Only 100 MB", status.edit_text.await_args.args[0])




class StopCommandTests(unittest.IsolatedAsyncioTestCase):
    def _update(self, user_id=123456789):
        status = SimpleNamespace(edit_text=AsyncMock())
        message = SimpleNamespace(reply_text=AsyncMock(return_value=status))
        return SimpleNamespace(
            message=message,
            effective_user=SimpleNamespace(id=user_id),
        ), status

    async def test_stop_cancels_only_own_download_and_quality_prompt(self):
        async def waiting():
            await asyncio.Event().wait()

        own = asyncio.create_task(waiting())
        other = asyncio.create_task(waiting())
        await asyncio.sleep(0)
        update, status = self._update()
        with (
            patch.dict(bot.active_download_tasks, {123456789: {own}, 987654321: {other}}, clear=True),
            patch.dict(
                bot.pending_live,
                {"mine": ("https://example.com/a", 123456789, 1.0),
                 "other": ("https://example.com/b", 987654321, 1.0)},
                clear=True,
            ),
        ):
            try:
                await bot.stop_command(update, None)
                self.assertTrue(own.cancelled())
                self.assertFalse(other.cancelled())
                self.assertNotIn("mine", bot.pending_live)
                self.assertIn("other", bot.pending_live)
                self.assertIn("Stopped 1 download", status.edit_text.await_args.args[0])
            finally:
                other.cancel()
                await asyncio.gather(other, return_exceptions=True)

    async def test_unauthorized_user_cannot_stop_another_users_job(self):
        async def waiting():
            await asyncio.Event().wait()

        other = asyncio.create_task(waiting())
        await asyncio.sleep(0)
        update, _ = self._update(user_id=987654321)
        with patch.dict(bot.active_download_tasks, {123456789: {other}}, clear=True):
            try:
                await bot.stop_command(update, None)
                self.assertFalse(other.cancelled())
                self.assertIn("not authorized", update.message.reply_text.await_args.args[0])
            finally:
                other.cancel()
                await asyncio.gather(other, return_exceptions=True)

    async def test_stop_live_recording_uses_existing_safe_finalization(self):
        job = bot.LiveJob(
            job_id="stop-test",
            process=SimpleNamespace(returncode=None),
            output_dir=Path(_TEST_ROOT.name) / "stop-test",
            source_url="https://example.com/live",
            title="Test live",
            log_path=Path(_TEST_ROOT.name) / "stop-test" / "live.log",
            quality="720p",
        )
        update, status = self._update()

        async def stop_process(current_job):
            current_job.process.returncode = 0

        with (
            patch.object(bot, "active_live_jobs", {job.job_id: (job, 123456789)}),
            patch.object(bot.downloader, "stop_live_recording", new=AsyncMock(side_effect=stop_process)) as stop,
        ):
            await bot.stop_command(update, None)

        stop.assert_awaited_once_with(job)
        self.assertTrue(job.stop_requested)
        self.assertIn("Finalizing now", status.edit_text.await_args.args[0])

    async def test_cancelled_queued_download_updates_status(self):
        update, status = self._update()
        update.message.chat = SimpleNamespace(send_action=AsyncMock())
        await bot.semaphore.acquire()
        try:
            with patch.object(bot.downloader, "is_live_url", return_value=False):
                task = asyncio.create_task(bot.process_url(update, "https://example.com/video.mp4"))
                await asyncio.sleep(0)
                task.cancel()
                result = await asyncio.gather(task, return_exceptions=True)
            self.assertIsInstance(result[0], asyncio.CancelledError)
            status.edit_text.assert_awaited_with("⏹ Download stopped with /stop. No completed files to send.")
        finally:
            bot.semaphore.release()

    async def test_tracked_task_cancellation_preserves_update_worker(self):
        started = asyncio.Event()

        async def download():
            started.set()
            await asyncio.Event().wait()

        with patch.dict(bot.active_download_tasks, {}, clear=True):
            handler = asyncio.create_task(
                bot.run_tracked_user_task(123456789, download(), bot.active_download_tasks)
            )
            await asyncio.wait_for(started.wait(), timeout=1)
            next(iter(bot.active_download_tasks[123456789])).cancel()
            await asyncio.wait_for(handler, timeout=1)
            self.assertNotIn(123456789, bot.active_download_tasks)


class StoppedDownloadRecoveryTests(unittest.IsolatedAsyncioTestCase):
    async def test_x_profile_stop_uploads_completed_videos_and_cleans_workspace(self):
        started = asyncio.Event()
        output_dirs = []
        status = SimpleNamespace(edit_text=AsyncMock(), delete=AsyncMock())
        update = SimpleNamespace(
            message=SimpleNamespace(
                reply_text=AsyncMock(return_value=status),
                chat=SimpleNamespace(send_action=AsyncMock()),
            ),
        )

        async def unfinished_profile(url, output_dir, **kwargs):
            output_dirs.append(output_dir)
            media = output_dir / "x-profile-source"
            media.mkdir()
            for index in range(5):
                (media / f"clip{index}.mp4").write_bytes(f"completed video {index}".encode())
            (media / "incomplete.mp4.part").write_bytes(b"still downloading")
            started.set()
            await asyncio.Event().wait()

        with tempfile.TemporaryDirectory() as temp_dir:
            test_settings = SimpleNamespace(
                temp_root=temp_dir,
                min_free_disk_mb=0,
                max_file_size_mb=50,
                download_timeout_seconds=60,
                x_cookies_file="",
                download_proxy_urls=(),
                download_proxy_domains=(),
            )
            with (
                patch.object(bot, "settings", test_settings),
                patch.object(bot, "require_minimum_free_space"),
                patch.object(bot.downloader, "is_live_url", return_value=False),
                patch.object(bot, "is_x_profile_url", return_value=True),
                patch.object(bot, "download_x_profile_video_archives", side_effect=unfinished_profile),
                patch.object(bot, "send_result", new=AsyncMock(return_value=True)) as send,
            ):
                task = asyncio.create_task(bot.process_url(update, "https://x.com/example_user"))
                await asyncio.wait_for(started.wait(), timeout=1)
                bot.stop_partial_delivery_tasks.add(task)
                task.cancel()
                cancelled = await asyncio.gather(task, return_exceptions=True)
                bot.stop_partial_delivery_tasks.discard(task)
            self.assertIsInstance(cancelled[0], asyncio.CancelledError)
            send.assert_awaited_once()
            recovered = send.await_args.args[1].path
            # The upload used an archive of the five completed video files.
            self.assertEqual(send.await_args.args[1].title, "Recovered 5 completed file(s)")
            self.assertIn("Sent 5 completed file(s)", status.edit_text.await_args.args[0])
            self.assertFalse(output_dirs[0].exists())
            self.assertEqual(recovered.suffix, ".zip")

    async def test_stop_with_no_complete_files_does_not_upload_partials(self):
        status = SimpleNamespace(edit_text=AsyncMock())
        update = SimpleNamespace(
            message=SimpleNamespace(
                reply_text=AsyncMock(return_value=status),
                chat=SimpleNamespace(send_action=AsyncMock()),
            ),
        )
        started = asyncio.Event()

        async def unfinished_download(url, output_dir, **kwargs):
            (output_dir / ".incomplete.mp4.part").write_bytes(b"unusable")
            started.set()
            await asyncio.Event().wait()

        with tempfile.TemporaryDirectory() as temp_dir:
            test_settings = SimpleNamespace(
                temp_root=temp_dir,
                min_free_disk_mb=0,
                max_file_size_mb=50,
                download_timeout_seconds=60,
                x_cookies_file="",
                download_proxy_urls=(),
                download_proxy_domains=(),
            )
            with (
                patch.object(bot, "settings", test_settings),
                patch.object(bot, "require_minimum_free_space"),
                patch.object(bot.downloader, "is_live_url", return_value=False),
                patch.object(bot, "is_x_profile_url", return_value=True),
                patch.object(bot, "download_x_profile_video_archives", side_effect=unfinished_download),
                patch.object(bot, "send_result", new=AsyncMock(return_value=True)) as send,
            ):
                task = asyncio.create_task(bot.process_url(update, "https://x.com/example_user"))
                await asyncio.wait_for(started.wait(), timeout=1)
                bot.stop_partial_delivery_tasks.add(task)
                task.cancel()
                await asyncio.gather(task, return_exceptions=True)
                bot.stop_partial_delivery_tasks.discard(task)
            send.assert_not_awaited()
            status.edit_text.assert_awaited_with("⏹ Download stopped with /stop. No completed files to send.")



class ScheduleHistoryImprovementsTests(unittest.IsolatedAsyncioTestCase):
    def test_progress_and_pagination(self):
        owner = 123456789
        rows = {str(i): {"owner": owner, "url": "https://example.invalid/live",
                         "state": "waiting", "delay": 0, "duration": 2400,
                         "recorded_seconds": 900, "quality": "480p", "expires": 1797264000}
                for i in range(20)}
        scheduler = SimpleNamespace(rows=rows, online_since={}, started_at={}, finalizing=set(),
                                    last_check={"0": (0, "offline")})
        text, keyboard = bot.schedule_list_view(scheduler, owner)
        self.assertIn("37.5% saved", text)
        self.assertIn("Last checked: 01 Jan 05:30:00 IST", text)
        self.assertIn("Page 1/4", text)
        self.assertLess(len(text), 4096)
        self.assertIn("sm:list:p1", [b.callback_data for row in keyboard.inline_keyboard for b in row])
        text, _ = bot.schedule_list_view(scheduler, owner, 3)
        self.assertIn("Page 4/4", text)
        self.assertIn("0.0% saved", bot.schedule_progress_text({"duration": 2400}))

    async def test_reminder_persists_and_rearms_after_extension(self):
        owner = 123456789
        with tempfile.TemporaryDirectory() as temp:
            db = Path(temp) / "jobs.sqlite3"
            store = bot.LiveJobStore(db)
            now = time.time()
            row = {"owner": owner, "chat": owner, "url": "https://example.invalid/live",
                   "duration": 2400, "expires": now + 600}
            app = SimpleNamespace(bot_data={"recording_scheduler": SimpleNamespace(rows={"a": row})},
                                  bot=SimpleNamespace(send_message=AsyncMock()))
            with patch.object(bot, "live_job_store", store):
                await bot.send_due_schedule_reminders(app)
                await bot.send_due_schedule_reminders(app)
            app.bot.send_message.assert_awaited_once()
            markup = app.bot.send_message.await_args.kwargs["reply_markup"]
            self.assertEqual(markup.inline_keyboard[0][0].callback_data, "sm:a:extend")
            with patch.object(bot, "live_job_store", bot.LiveJobStore(db)):
                await bot.send_due_schedule_reminders(app)
                app.bot.send_message.assert_awaited_once()
                row["expires"] += 7 * 86400
                await bot.send_due_schedule_reminders(app)
                app.bot.send_message.assert_awaited_once()
                with patch.object(bot.time, "time", return_value=row["expires"] - 60):
                    await bot.send_due_schedule_reminders(app)
            self.assertEqual(app.bot.send_message.await_count, 2)

    def test_history_metadata_and_owner_scope(self):
        with tempfile.TemporaryDirectory() as temp:
            store = bot.LiveJobStore(Path(temp) / "jobs.sqlite3")
            for owner in (123456789, 999):
                store.create_job(job_id=str(owner), chat_id=owner, user_id=owner,
                                 source_url="https://example.invalid/live", title=f"Fixture {owner}",
                                 quality="480p", output_dir=temp, log_path=Path(temp) / "log")
            key = "123456789"
            store.record_media_metadata(key, 10485760, 120)
            store.set_state(key, "upload_pending", media_path=Path(temp) / "test.mp4")
            self.assertTrue(store.claim_upload(key, Path(temp) / "test.mp4"))
            store.set_state(key, "upload_pending")
            with patch.object(bot, "live_job_store", store):
                text, _ = bot.recording_history_view(123456789)
                self.assertIn("Retry queued", text)
                self.assertIn("Upload attempts: 1/5", text)
                self.assertIn("2.0 min · 10.0 MiB", text)
                self.assertNotIn("Fixture 999", text)
                self.assertIn("Unknown duration", bot.recording_history_view(999)[0])
            reopened = bot.LiveJobStore(Path(temp) / "jobs.sqlite3")
            self.assertEqual(reopened.get_history_for_owner(123456789)[0]["duration_seconds"], 120)


if __name__ == "__main__":
    unittest.main()
