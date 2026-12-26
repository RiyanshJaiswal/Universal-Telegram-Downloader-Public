from __future__ import annotations

import tempfile
import unittest
import zipfile
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

from x_downloader import (
    download_x_status_media,
    download_x_profile_video_archives,
    is_x_profile_url,
    normalize_x_profile_media_url,
)



class XStatusDownloadTests(unittest.IsolatedAsyncioTestCase):
    async def test_enables_gallery_dl_unavailable_media_option(self):
        with tempfile.TemporaryDirectory() as temp_dir:
            output_dir = Path(temp_dir)
            process = SimpleNamespace(returncode=0)

            async def fake_create_subprocess_exec(*command, **kwargs):
                media_dir = Path(command[command.index("--directory") + 1])
                media_dir.mkdir(parents=True, exist_ok=True)
                (media_dir / "video.mp4").write_bytes(b"video")
                return process

            with (
                patch("x_downloader.shutil.which", return_value="/usr/bin/gallery-dl"),
                patch("x_downloader.asyncio.create_subprocess_exec", side_effect=fake_create_subprocess_exec) as spawn,
                patch(
                    "x_downloader._communicate_with_storage_guard",
                    new=AsyncMock(return_value=(b"", b"")),
                ),
            ):
                media, title = await download_x_status_media(
                    "https://x.com/example_user/status/123456789",
                    output_dir,
                    max_file_size_bytes=1024 * 1024,
                    timeout_seconds=60,
                )

            command = spawn.await_args.args
            option_index = command.index("--option")
            self.assertEqual(command[option_index + 1], "extractor.twitter.unavailable=true")
            self.assertEqual(len(media), 1)
            self.assertEqual(title, "X post 123456789")

    async def test_reports_x_local_regulation_restriction_from_extractor(self):
        with tempfile.TemporaryDirectory() as temp_dir:
            process = SimpleNamespace(returncode=0)

            async def fake_create_subprocess_exec(*command, **kwargs):
                return process

            with (
                patch("x_downloader.shutil.which", return_value="/usr/bin/gallery-dl"),
                patch("x_downloader.asyncio.create_subprocess_exec", side_effect=fake_create_subprocess_exec),
                patch(
                    "x_downloader._communicate_with_storage_guard",
                    new=AsyncMock(
                        return_value=(
                            b"",
                            b"[twitter][debug] Skipping post (Due to local regulations, this content is restricted on X.)",
                        )
                    ),
                ),
            ):
                with self.assertRaisesRegex(RuntimeError, "restricted in the current region"):
                    await download_x_status_media(
                        "https://x.com/example_user/status/123456789",
                        Path(temp_dir),
                        max_file_size_bytes=1024 * 1024,
                        timeout_seconds=60,
                    )

class XProfileURLTests(unittest.TestCase):
    def test_recognizes_profile_roots_and_media_tabs(self):
        self.assertTrue(is_x_profile_url("https://x.com/example_user"))
        self.assertTrue(is_x_profile_url("https://twitter.com/example_user/media?tab=media"))
        self.assertTrue(is_x_profile_url("https://www.x.com/example_user/"))

    def test_does_not_treat_post_or_non_profile_routes_as_profiles(self):
        self.assertFalse(is_x_profile_url("https://x.com/example_user/status/123456789"))
        self.assertFalse(is_x_profile_url("https://x.com/i/status/123456789"))
        self.assertFalse(is_x_profile_url("https://x.com/home"))
        self.assertFalse(is_x_profile_url("https://notx.com/example_user"))

    def test_normalizes_profile_to_media_timeline(self):
        self.assertEqual(
            normalize_x_profile_media_url("https://twitter.com/example_user?ref=profile"),
            "https://x.com/example_user/media",
        )


class XProfileDownloadTests(unittest.IsolatedAsyncioTestCase):
    async def test_downloads_only_video_files_and_builds_zip_parts_within_limit(self):
        with tempfile.TemporaryDirectory() as temp_dir:
            output_dir = Path(temp_dir)
            process = SimpleNamespace(returncode=0)

            async def fake_create_subprocess_exec(*command, **kwargs):
                media_dir = Path(command[command.index("--directory") + 1])
                media_dir.mkdir(parents=True, exist_ok=True)
                (media_dir / "video-1.mp4").write_bytes(b"1" * 700_000)
                (media_dir / "video-2.mp4").write_bytes(b"2" * 700_000)
                (media_dir / "photo.jpg").write_bytes(b"not a video")
                return process

            with (
                patch("x_downloader.shutil.which", return_value="/usr/bin/gallery-dl"),
                patch("x_downloader.asyncio.create_subprocess_exec", side_effect=fake_create_subprocess_exec) as spawn,
                patch("x_downloader._communicate_with_storage_guard", new=AsyncMock(return_value=(b"", b""))),
            ):
                archives, video_count, skipped = await download_x_profile_video_archives(
                    "https://x.com/example_user",
                    output_dir,
                    max_file_size_bytes=1024 * 1024,
                    timeout_seconds=60,
                )

            self.assertEqual(video_count, 2)
            self.assertEqual(skipped, 0)
            self.assertEqual(len(archives), 2)
            self.assertTrue(all(path.stat().st_size <= 1024 * 1024 for path in archives))
            self.assertIn("https://x.com/example_user/media", spawn.await_args.args)
            command = spawn.await_args.args
            self.assertIn("--filter", command)
            self.assertIn("--no-input", command)
            for archive_path in archives:
                with zipfile.ZipFile(archive_path) as archive:
                    self.assertEqual(len(archive.namelist()), 1)
                    self.assertTrue(archive.namelist()[0].endswith(".mp4"))


    async def test_profile_download_uses_private_cookie_copy_and_preserves_original(self):
        with tempfile.TemporaryDirectory() as temp_dir:
            output_dir = Path(temp_dir)
            cookie_file = output_dir / "x-cookies.txt"
            original_contents = (
                "# Netscape HTTP Cookie File\n"
                ".example.com\tTRUE\t/\tFALSE\t0\tsession\tsecret\n"
            )
            cookie_file.write_text(original_contents, encoding="utf-8")
            process = SimpleNamespace(returncode=0)
            captured_cookie_path = None

            async def fake_create_subprocess_exec(*command, **kwargs):
                nonlocal captured_cookie_path
                cookie_path = Path(command[command.index("--cookies") + 1])
                captured_cookie_path = cookie_path
                self.assertNotEqual(cookie_path, cookie_file)
                self.assertEqual(cookie_path.read_text(encoding="utf-8"), original_contents)
                self.assertEqual(cookie_path.stat().st_mode & 0o777, 0o600)
                # Simulate gallery-dl writing back a refreshed cookie jar.
                cookie_path.write_text("# updated by gallery-dl\n", encoding="utf-8")
                media_dir = Path(command[command.index("--directory") + 1])
                media_dir.mkdir(parents=True, exist_ok=True)
                (media_dir / "video.mp4").write_bytes(b"video")
                return process

            with (
                patch("x_downloader.shutil.which", return_value="/usr/bin/gallery-dl"),
                patch("x_downloader.asyncio.create_subprocess_exec", side_effect=fake_create_subprocess_exec) as spawn,
                patch("x_downloader._communicate_with_storage_guard", new=AsyncMock(return_value=(b"", b""))),
            ):
                await download_x_profile_video_archives(
                    "https://x.com/example_user",
                    output_dir,
                    max_file_size_bytes=1024 * 1024,
                    timeout_seconds=60,
                    cookies_file=cookie_file,
                )

            command = spawn.await_args.args
            self.assertEqual(command[command.index("--cookies") + 1], str(captured_cookie_path))
            self.assertFalse(captured_cookie_path.exists())
            self.assertEqual(cookie_file.read_text(encoding="utf-8"), original_contents)

    async def test_rejects_missing_cookie_file(self):
        with tempfile.TemporaryDirectory() as temp_dir:
            with patch("x_downloader.shutil.which", return_value="/usr/bin/gallery-dl"):
                with self.assertRaisesRegex(RuntimeError, "cookies file does not exist"):
                    await download_x_profile_video_archives(
                        "https://x.com/example_user",
                        Path(temp_dir),
                        max_file_size_bytes=1024 * 1024,
                        timeout_seconds=60,
                        cookies_file=Path(temp_dir) / "missing.txt",
                    )

    async def test_reports_no_video_media(self):
        with tempfile.TemporaryDirectory() as temp_dir:
            process = SimpleNamespace(returncode=0)

            async def fake_create_subprocess_exec(*command, **kwargs):
                media_dir = Path(command[command.index("--directory") + 1])
                media_dir.mkdir(parents=True, exist_ok=True)
                (media_dir / "photo.jpg").write_bytes(b"image")
                return process

            with (
                patch("x_downloader.shutil.which", return_value="/usr/bin/gallery-dl"),
                patch("x_downloader.asyncio.create_subprocess_exec", side_effect=fake_create_subprocess_exec),
                patch("x_downloader._communicate_with_storage_guard", new=AsyncMock(return_value=(b"", b""))),
            ):
                with self.assertRaisesRegex(RuntimeError, "No downloadable videos"):
                    await download_x_profile_video_archives(
                        "https://x.com/example_user",
                        Path(temp_dir),
                        max_file_size_bytes=1024 * 1024,
                        timeout_seconds=60,
                    )

    async def test_reports_gallery_dl_missing_from_runtime(self):
        with tempfile.TemporaryDirectory() as temp_dir:
            with patch("x_downloader.shutil.which", return_value=None):
                with self.assertRaisesRegex(RuntimeError, "gallery-dl is not installed"):
                    await download_x_profile_video_archives(
                        "https://x.com/example_user",
                        Path(temp_dir),
                        max_file_size_bytes=1024 * 1024,
                        timeout_seconds=60,
                    )


if __name__ == "__main__":
    unittest.main()
