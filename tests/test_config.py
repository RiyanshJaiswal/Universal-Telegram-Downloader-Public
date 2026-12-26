from __future__ import annotations

import os
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from config import _parse_allowed_user_ids, is_telegram_user_allowed, load_settings


class ConfigTests(unittest.TestCase):
    def test_allowlist_is_required(self):
        with patch.dict(os.environ, {"BOT_TOKEN": "test-token"}, clear=True):
            with self.assertRaisesRegex(RuntimeError, "ALLOWED_TELEGRAM_USER_IDS is not set"):
                load_settings()

    def test_allowlist_parses_and_deduplicates_ids(self):
        self.assertEqual(
            _parse_allowed_user_ids(" 123456789, 987654321,123456789 "),
            frozenset({123456789, 987654321}),
        )

    def test_allowlist_rejects_invalid_ids(self):
        for value in ("abc", "123,abc", "123,", "0", "-123"):
            with self.subTest(value=value):
                with self.assertRaises(RuntimeError):
                    _parse_allowed_user_ids(value)

    def test_authorization_allows_only_explicit_user_ids(self):
        allowed = frozenset({123456789, 987654321})
        self.assertTrue(is_telegram_user_allowed(123456789, allowed))
        self.assertFalse(is_telegram_user_allowed(555555555, allowed))
        self.assertFalse(is_telegram_user_allowed(None, allowed))

    def test_threads_cookies_file_is_loaded_when_configured(self):
        with tempfile.TemporaryDirectory() as temp_dir:
            cookie_file = Path(temp_dir) / "threads-cookies.txt"
            cookie_file.write_text("# Netscape HTTP Cookie File\\n", encoding="utf-8")
            with patch.dict(os.environ, {
                "BOT_TOKEN": "test-token",
                "ALLOWED_TELEGRAM_USER_IDS": "123456789",
                "THREADS_COOKIES_FILE": str(cookie_file),
            }, clear=True):
                settings = load_settings()
            self.assertEqual(settings.threads_cookies_file, str(cookie_file))

    def test_missing_threads_cookies_file_is_rejected(self):
        with patch.dict(os.environ, {
            "BOT_TOKEN": "test-token",
            "ALLOWED_TELEGRAM_USER_IDS": "123456789",
            "THREADS_COOKIES_FILE": "/definitely/missing/threads-cookies.txt",
        }, clear=True):
            with self.assertRaisesRegex(RuntimeError, "THREADS_COOKIES_FILE"):
                load_settings()

    def test_hosted_telegram_api_defaults_to_50_mb(self):
        with patch.dict(os.environ, {
            "BOT_TOKEN": "test-token",
            "ALLOWED_TELEGRAM_USER_IDS": "123456789,987654321",
        }, clear=True):
            settings = load_settings()
        self.assertEqual(settings.max_file_size_mb, 50)
        self.assertEqual(settings.max_concurrent_live_recordings, 10)

    def test_explicit_live_recording_limit_is_respected(self):
        with patch.dict(os.environ, {
            "BOT_TOKEN": "test-token",
            "ALLOWED_TELEGRAM_USER_IDS": "123456789",
            "MAX_CONCURRENT_LIVE_RECORDINGS": "3",
        }, clear=True):
            self.assertEqual(load_settings().max_concurrent_live_recordings, 3)

    def test_local_bot_api_allows_2000_mb_default(self):
        with patch.dict(os.environ, {
            "BOT_TOKEN": "test-token",
            "ALLOWED_TELEGRAM_USER_IDS": "123456789,987654321",
            "TELEGRAM_BASE_URL": "http://telegram-bot-api:8081",
        }, clear=True):
            settings = load_settings()
        self.assertEqual(settings.max_file_size_mb, 2000)
        self.assertEqual(settings.telegram_base_url, "http://telegram-bot-api:8081/bot")
        self.assertEqual(settings.telegram_base_file_url, "http://telegram-bot-api:8081/file/bot")

    def test_file_url_is_not_double_nested_when_base_url_ends_in_bot(self):
        with patch.dict(os.environ, {
            "BOT_TOKEN": "test-token",
            "ALLOWED_TELEGRAM_USER_IDS": "123456789,987654321",
            "TELEGRAM_BASE_URL": "http://telegram-bot-api:8081/bot",
        }, clear=True):
            settings = load_settings()
        self.assertEqual(settings.telegram_base_file_url, "http://telegram-bot-api:8081/file/bot")

    def test_hosted_api_limit_is_not_configurable_above_50_mb(self):
        with patch.dict(os.environ, {
            "BOT_TOKEN": "test-token",
            "ALLOWED_TELEGRAM_USER_IDS": "123456789,987654321",
            "MAX_FILE_SIZE_MB": "2000",
        }, clear=True):
            settings = load_settings()
        self.assertEqual(settings.max_file_size_mb, 50)

    def test_failed_live_job_retention_defaults_to_30_days(self):
        with patch.dict(os.environ, {
            "BOT_TOKEN": "test-token",
            "ALLOWED_TELEGRAM_USER_IDS": "123456789",
        }, clear=True):
            settings = load_settings()
        self.assertEqual(settings.live_failed_job_retention_days, 30)

    def test_failed_live_job_retention_can_be_disabled(self):
        with patch.dict(os.environ, {
            "BOT_TOKEN": "test-token",
            "ALLOWED_TELEGRAM_USER_IDS": "123456789",
            "LIVE_FAILED_JOB_RETENTION_DAYS": "0",
        }, clear=True):
            settings = load_settings()
        self.assertEqual(settings.live_failed_job_retention_days, 0)

    def test_negative_failed_live_job_retention_is_clamped_to_disabled(self):
        with patch.dict(os.environ, {
            "BOT_TOKEN": "test-token",
            "ALLOWED_TELEGRAM_USER_IDS": "123456789",
            "LIVE_FAILED_JOB_RETENTION_DAYS": "-5",
        }, clear=True):
            settings = load_settings()
        self.assertEqual(settings.live_failed_job_retention_days, 0)

    def test_minimum_free_disk_defaults_to_512_mb(self):
        with patch.dict(os.environ, {
            "BOT_TOKEN": "test-token",
            "ALLOWED_TELEGRAM_USER_IDS": "123456789",
        }, clear=True):
            settings = load_settings()
        self.assertEqual(settings.min_free_disk_mb, 512)

    def test_minimum_free_disk_can_be_configured_or_disabled(self):
        with patch.dict(os.environ, {
            "BOT_TOKEN": "test-token",
            "ALLOWED_TELEGRAM_USER_IDS": "123456789",
            "MIN_FREE_DISK_MB": "1024",
        }, clear=True):
            settings = load_settings()
        self.assertEqual(settings.min_free_disk_mb, 1024)

        with patch.dict(os.environ, {
            "BOT_TOKEN": "test-token",
            "ALLOWED_TELEGRAM_USER_IDS": "123456789",
            "MIN_FREE_DISK_MB": "0",
        }, clear=True):
            settings = load_settings()
        self.assertEqual(settings.min_free_disk_mb, 0)

    def test_negative_minimum_free_disk_is_clamped_to_disabled(self):
        with patch.dict(os.environ, {
            "BOT_TOKEN": "test-token",
            "ALLOWED_TELEGRAM_USER_IDS": "123456789",
            "MIN_FREE_DISK_MB": "-100",
        }, clear=True):
            settings = load_settings()
        self.assertEqual(settings.min_free_disk_mb, 0)

    def test_local_api_limit_is_clamped_to_2000_mb(self):
        with patch.dict(os.environ, {
            "BOT_TOKEN": "test-token",
            "ALLOWED_TELEGRAM_USER_IDS": "123456789,987654321",
            "TELEGRAM_BASE_URL": "http://telegram-bot-api:8081",
            "MAX_FILE_SIZE_MB": "5000",
        }, clear=True):
            settings = load_settings()
        self.assertEqual(settings.max_file_size_mb, 2000)



if __name__ == "__main__":
    unittest.main()
