from __future__ import annotations

import os
import tempfile
import unittest
from pathlib import Path
from unittest.mock import AsyncMock, patch

import httpx

from host_downloaders import _bunkr_album_pages, _download_file, _trusted_bunkr_signer, _unique_filename
from url_security import UnsafeURL


class HostDownloaderTests(unittest.TestCase):
    def test_bunkr_signer_allows_expected_cdn_host(self):
        with patch.dict(os.environ, {"BUNKR_SIGN_ALLOWED_HOSTS": "cdn.cr"}):
            self.assertTrue(_trusted_bunkr_signer("https://cdn.cr/sign"))
            self.assertTrue(_trusted_bunkr_signer("https://api.cdn.cr/sign"))

    def test_bunkr_signer_rejects_lookalike_and_http_hosts(self):
        with patch.dict(os.environ, {"BUNKR_SIGN_ALLOWED_HOSTS": "cdn.cr"}):
            self.assertFalse(_trusted_bunkr_signer("https://cdn.cr.attacker.invalid/sign"))
            self.assertFalse(_trusted_bunkr_signer("http://cdn.cr/sign"))
            self.assertFalse(_trusted_bunkr_signer("https://user@cdn.cr/sign"))

    def test_bunkr_signer_supports_explicit_extra_allowlist(self):
        with patch.dict(os.environ, {"BUNKR_SIGN_ALLOWED_HOSTS": "cdn.cr,cdn.example"}):
            self.assertTrue(_trusted_bunkr_signer("https://media.cdn.example/sign"))

    def test_duplicate_archive_names_are_made_unique_case_insensitively(self):
        used: set[str] = set()
        self.assertEqual(_unique_filename("video.mp4", used, 1), "video.mp4")
        self.assertEqual(_unique_filename("VIDEO.MP4", used, 2), "VIDEO-2.MP4")
        self.assertEqual(_unique_filename("video.mp4", used, 3), "video-3.mp4")



class BunkrStreamingDownloadTests(unittest.IsolatedAsyncioTestCase):
    async def test_streams_file_to_destination(self):
        with tempfile.TemporaryDirectory() as temp_dir:
            destination = Path(temp_dir) / "video.mp4"
            payload = b"small test video"

            def handler(request: httpx.Request) -> httpx.Response:
                return httpx.Response(200, content=payload, request=request)

            async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
                with patch("host_downloaders.validate_public_http_url", new=AsyncMock()):
                    size = await _download_file(
                        client, "https://cdn.cr/video.mp4", destination, 1024,
                        {"User-Agent": "test"},
                    )

            self.assertEqual(size, len(payload))
            self.assertEqual(destination.read_bytes(), payload)
            self.assertEqual(list(Path(temp_dir).glob("*.part")), [])

    async def test_rejects_oversized_stream_and_removes_partial_file(self):
        with tempfile.TemporaryDirectory() as temp_dir:
            destination = Path(temp_dir) / "video.mp4"

            def handler(request: httpx.Request) -> httpx.Response:
                # Deliberately under-report the length so the streaming guard
                # itself is tested, not only the Content-Length pre-check.
                return httpx.Response(
                    200, headers={"Content-Length": "4"},
                    content=b"this is larger than the configured limit",
                    request=request,
                )

            async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
                with (
                    patch("host_downloaders.validate_public_http_url", new=AsyncMock()),
                    self.assertRaisesRegex(RuntimeError, "exceeds configured"),
                ):
                    await _download_file(
                        client, "https://cdn.cr/video.mp4", destination, 8,
                        {"User-Agent": "test"},
                    )

            self.assertFalse(destination.exists())
            self.assertEqual(list(Path(temp_dir).iterdir()), [])

    async def test_validates_every_public_media_redirect_before_following(self):
        with tempfile.TemporaryDirectory() as temp_dir:
            destination = Path(temp_dir) / "redirected.mp4"
            requests = []

            def handler(request: httpx.Request) -> httpx.Response:
                requests.append(str(request.url))
                if request.url.host == "cdn.cr":
                    return httpx.Response(
                        302,
                        headers={"Location": "https://media.cdn.example/final.mp4"},
                        request=request,
                    )
                return httpx.Response(200, content=b"redirected media", request=request)

            validator = AsyncMock()
            async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
                with patch("host_downloaders.validate_public_http_url", new=validator):
                    size = await _download_file(
                        client,
                        "https://cdn.cr/start.mp4",
                        destination,
                        1024,
                        {"User-Agent": "test"},
                    )

            self.assertEqual(size, len(b"redirected media"))
            self.assertEqual(destination.read_bytes(), b"redirected media")
            self.assertEqual(
                requests,
                ["https://cdn.cr/start.mp4", "https://media.cdn.example/final.mp4"],
            )
            self.assertEqual(
                [call.args[0] for call in validator.await_args_list],
                ["https://cdn.cr/start.mp4", "https://media.cdn.example/final.mp4"],
            )

    async def test_blocks_private_media_redirect_and_removes_partial_file(self):
        with tempfile.TemporaryDirectory() as temp_dir:
            destination = Path(temp_dir) / "blocked.mp4"

            def handler(request: httpx.Request) -> httpx.Response:
                return httpx.Response(
                    302,
                    headers={"Location": "http://127.0.0.1/admin"},
                    request=request,
                )

            validator = AsyncMock(side_effect=[None, UnsafeURL("private target blocked")])
            async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
                with (
                    patch("host_downloaders.validate_public_http_url", new=validator),
                    self.assertRaisesRegex(UnsafeURL, "private target blocked"),
                ):
                    await _download_file(
                        client,
                        "https://cdn.cr/start.mp4",
                        destination,
                        1024,
                        {"User-Agent": "test"},
                    )

            self.assertEqual(validator.await_count, 2)
            self.assertFalse(destination.exists())
            self.assertFalse(destination.with_name(".blocked.mp4.part").exists())

    async def test_rejects_https_to_http_media_redirect(self):
        with tempfile.TemporaryDirectory() as temp_dir:
            destination = Path(temp_dir) / "downgrade.mp4"

            def handler(request: httpx.Request) -> httpx.Response:
                return httpx.Response(
                    302,
                    headers={"Location": "http://cdn.cr/insecure.mp4"},
                    request=request,
                )

            validator = AsyncMock()
            async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
                with (
                    patch("host_downloaders.validate_public_http_url", new=validator),
                    self.assertRaisesRegex(RuntimeError, "must remain HTTPS"),
                ):
                    await _download_file(
                        client,
                        "https://cdn.cr/start.mp4",
                        destination,
                        1024,
                        {"User-Agent": "test"},
                    )

            self.assertEqual(
                [call.args[0] for call in validator.await_args_list],
                ["https://cdn.cr/start.mp4", "http://cdn.cr/insecure.mp4"],
            )
            self.assertFalse(destination.exists())
            self.assertFalse(destination.with_name(".downgrade.mp4.part").exists())

    async def test_album_page_redirect_can_move_to_another_bunkr_domain(self):
        def handler(request: httpx.Request) -> httpx.Response:
            if request.url.host == "bunkr.si":
                return httpx.Response(
                    302,
                    headers={"Location": "https://bunkr.com/a/album-1"},
                    request=request,
                )
            return httpx.Response(
                200,
                text='<html><a href="/f/file-1">file</a></html>',
                request=request,
            )

        validator = AsyncMock()
        async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
            with patch("host_downloaders.validate_public_http_url", new=validator):
                pages = await _bunkr_album_pages(client, "https://bunkr.si/a/album-1")

        self.assertEqual(pages, ["https://bunkr.com/f/file-1"])
        self.assertEqual(
            [call.args[0] for call in validator.await_args_list],
            ["https://bunkr.si/a/album-1", "https://bunkr.com/a/album-1"],
        )

    async def test_rejects_empty_response(self):
        with tempfile.TemporaryDirectory() as temp_dir:
            destination = Path(temp_dir) / "empty.mp4"

            def handler(request: httpx.Request) -> httpx.Response:
                return httpx.Response(200, content=b"", request=request)

            async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
                with (
                    patch("host_downloaders.validate_public_http_url", new=AsyncMock()),
                    self.assertRaisesRegex(RuntimeError, "empty file"),
                ):
                    await _download_file(
                        client, "https://cdn.cr/empty.mp4", destination, 1024,
                        {"User-Agent": "test"},
                    )

            self.assertFalse(destination.exists())
            self.assertEqual(list(Path(temp_dir).iterdir()), [])

if __name__ == "__main__":
    unittest.main()
