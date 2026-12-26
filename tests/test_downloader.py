from __future__ import annotations

import asyncio

import json
import shutil
import subprocess
import tempfile
import unittest
from pathlib import Path
from unittest.mock import AsyncMock, patch

import httpx

from downloader import Downloader, LiveJob, HLS_RE, DASH_RE, parse_ytdlp_worker_result, to_official


class EpornerRoutingTests(unittest.IsolatedAsyncioTestCase):
    async def test_normalized_url_reaches_existing_worker(self):
        from downloader import DownloadResult

        with tempfile.TemporaryDirectory() as temp:
            folder = Path(temp)
            media = folder / "fixture.mp4"
            media.write_bytes(b"fixture")
            progress = folder / "progress.json"
            expected = "https://www.eporner.com/video-AbC123/fixture/?x=1"
            result = DownloadResult(media, "Fixture", "yt-dlp", expected)
            downloader = Downloader(timeout_seconds=30, download_dir=temp)
            worker = AsyncMock(return_value=result)
            with patch.object(downloader, "_run_ytdlp_worker", worker):
                actual = await downloader.download(
                    "http://eporner.com/video-AbC123/fixture/?x=1#player",
                    progress_file=progress, output_dir=folder,
                )
            worker.assert_awaited_once_with(expected, folder, progress, "")
            self.assertIs(actual, result)


    async def test_brand_normalizer_and_unmatched_url_reach_worker(self):
        from downloader import DownloadResult, OFFICIAL

        with tempfile.TemporaryDirectory() as temp:
            folder = Path(temp)
            media = folder / "fixture.mp4"
            media.write_bytes(b"fixture")
            downloader = Downloader(timeout_seconds=30, download_dir=temp)
            cases = [
                (f"https://cdn.prefix-{brand}42.invalid/fixture;p=1?q=2#fragment",
                 f"https://{'www.xnxx.com' if brand == 'xnxx' else canonical}/fixture;p=1?q=2")
                for brand, canonical in OFFICIAL.items()
            ]
            cases.append(("https://example.invalid/fixture?token=abc#original",
                          "https://example.invalid/fixture?token=abc#original"))
            for original, expected in cases:
                with self.subTest(original=original):
                    result = DownloadResult(media, "Fixture", "yt-dlp", expected)
                    worker = AsyncMock(return_value=result)
                    with patch.object(downloader, "_run_ytdlp_worker", worker):
                        actual = await downloader.download(original, output_dir=folder)
                    self.assertIs(actual, result)
                    worker.assert_awaited_once_with(expected, folder, None, "")


class NetworkFailureTests(unittest.IsolatedAsyncioTestCase):
    async def test_transient_page_failure_retries_once(self):
        from downloader import DownloadResult, classify_download_network_error
        with tempfile.TemporaryDirectory() as temp:
            folder = Path(temp)
            video = folder / "fixture.mp4"
            video.write_bytes(b"fixture")
            result = DownloadResult(video, "Fixture", "yt-dlp", "https://example.invalid/video")
            downloader = Downloader(timeout_seconds=30, download_dir=temp)
            error = RuntimeError("yt-dlp failed: Unable to download webpage: Connection reset by peer")
            self.assertEqual(classify_download_network_error(error), "transient")
            worker = AsyncMock(side_effect=[error, result])
            with patch.object(downloader, "_run_ytdlp_worker", worker), patch("downloader.asyncio.sleep", new=AsyncMock()):
                self.assertIs(await downloader.download("https://example.invalid/video", output_dir=folder), result)
                self.assertEqual(worker.await_count, 2)

    async def test_access_denial_is_not_retried(self):
        from downloader import classify_download_network_error
        with tempfile.TemporaryDirectory() as temp:
            downloader = Downloader(timeout_seconds=30, download_dir=temp)
            for message in ("HTTP Error 403: Forbidden", "HTTP Error 429: Too Many Requests", "certificate verify failed", "age verification"):
                error = RuntimeError("yt-dlp failed: Unable to download webpage: " + message + "; connection reset")
                self.assertEqual(classify_download_network_error(error), "restricted")
                worker = AsyncMock(side_effect=error)
                with patch.object(downloader, "_run_ytdlp_worker", worker):
                    with self.assertRaises(RuntimeError):
                        await downloader.download("https://example.invalid/video", output_dir=Path(temp))
                worker.assert_awaited_once()

    async def test_repeated_failure_does_not_loop(self):
        with tempfile.TemporaryDirectory() as temp:
            downloader = Downloader(timeout_seconds=30, download_dir=temp)
            worker = AsyncMock(side_effect=RuntimeError("Unable to download webpage: connection reset"))
            with patch.object(downloader, "_run_ytdlp_worker", worker), patch("downloader.asyncio.sleep", new=AsyncMock()):
                with self.assertRaises(RuntimeError):
                    await downloader.download("https://example.invalid/video", output_dir=Path(temp))
            self.assertEqual(worker.await_count, 2)


    async def test_restricted_manifest_does_not_use_second_engine(self):
        with tempfile.TemporaryDirectory() as temp:
            downloader = Downloader(timeout_seconds=30, download_dir=temp)
            for message in ("HTTP Error 403: Forbidden", "TLS handshake failed"):
                with self.subTest(message=message):
                    worker = AsyncMock(side_effect=RuntimeError(message))
                    fallback = AsyncMock()
                    with patch.object(downloader, "_run_ytdlp_worker", worker), patch.object(downloader, "download_with_streamlink", fallback):
                        with self.assertRaises(RuntimeError):
                            await downloader.download("https://example.invalid/fixture.m3u8", output_dir=Path(temp))
                    worker.assert_awaited_once()
                    fallback.assert_not_awaited()


class WorkerFailureSummaryTests(unittest.TestCase):
    def test_failure_categories_and_no_raw_urls(self):
        from downloader import summarize_worker_failure, classify_download_network_error
        cases = (
            (b"ERROR: The downloaded file is empty", "Downloaded media file is empty"),
            (b"ERROR: Failed to parse JSON", "Source returned invalid JSON"),
            (b"ERROR: yt-dlp finished but no media file was produced", "No media file was produced"),
            (b"Unable to download webpage: Connection reset by peer", "Unable to download webpage: connection interrupted or reset"),
        )
        for detail, expected in cases:
            with self.subTest(detail=detail):
                self.assertEqual(summarize_worker_failure(detail + b" https://example.invalid/?token=secret"), expected)
        denied = b"HTTP Error 403: Forbidden\n" + b"x" * 4000 + b"Connection reset by peer"
        self.assertEqual(classify_download_network_error(summarize_worker_failure(denied)), "restricted")


class YtDlpWorkerProtocolTests(unittest.TestCase):
    def test_ytdlp_options_include_configured_cookie_file(self):
        with tempfile.TemporaryDirectory() as temp_dir:
            cookie_file = Path(temp_dir) / "x-cookies.txt"
            cookie_file.write_text("# Netscape HTTP Cookie File\\n", encoding="utf-8")
            downloader = Downloader(timeout_seconds=30, download_dir=temp_dir, cookies_file=str(cookie_file))

            self.assertEqual(
                downloader._yt_dlp_options(
                    Path(temp_dir), url="https://x.com/example/status/123"
                )["cookiefile"],
                str(cookie_file),
            )

    def test_pornhub_uses_combined_480p_format(self):
        with tempfile.TemporaryDirectory() as temp_dir:
            downloader = Downloader(timeout_seconds=30, download_dir=temp_dir)

            options = downloader._yt_dlp_options(
                Path(temp_dir),
                url="https://www.pornhub.com/view_video.php?viewkey=example",
            )

            self.assertEqual(options["format"], "best[height<=480]/best")

    def test_eporner_prefers_combined_480p_without_site_cookies(self):
        with tempfile.TemporaryDirectory() as temp_dir:
            downloader = Downloader(timeout_seconds=30, download_dir=temp_dir,
                                    cookies_file="unused-x-cookies.txt",
                                    threads_cookies_file="unused-threads-cookies.txt")
            for host in ("eporner.com", "www.eporner.com"):
                with self.subTest(host=host):
                    options = downloader._yt_dlp_options(
                        Path(temp_dir), url=f"https://{host}/video-AbC123/fixture/",
                    )
                    self.assertEqual(options["format"], "best[height<=480]/best")
                    self.assertTrue(options["noplaylist"])
                    self.assertNotIn("cookiefile", options)
            self.assertEqual(downloader._yt_dlp_options(
                Path(temp_dir), url="https://eporner.com.attacker.invalid/video-AbC123/",
            )["format"], "bv*+ba/b")

    def test_additional_sites_reuse_generic_worker_options(self):
        with tempfile.TemporaryDirectory() as temp_dir:
            downloader = Downloader(timeout_seconds=30, download_dir=temp_dir,
                                    cookies_file="unused-x-cookies.txt",
                                    threads_cookies_file="unused-threads-cookies.txt")
            for host in ("xnxx.com", "youporn.com", "redtube.com", "spankbang.com",
                         "tube8.com", "tnaflix.com", "faphouse.com"):
                with self.subTest(host=host):
                    options = downloader._yt_dlp_options(
                        Path(temp_dir), url=f"https://www.{host}/fixture",
                    )
                    self.assertEqual(options["format"], "bv*+ba/b")
                    self.assertTrue(options["noplaylist"])
                    self.assertNotIn("cookiefile", options)

    def test_non_pornhub_sites_keep_existing_format_selector(self):
        with tempfile.TemporaryDirectory() as temp_dir:
            downloader = Downloader(timeout_seconds=30, download_dir=temp_dir)

            options = downloader._yt_dlp_options(
                Path(temp_dir),
                url="https://www.xvideos.com/video-example/title",
            )

            self.assertEqual(options["format"], "bv*+ba/b")

    def test_ytdlp_uses_threads_cookie_file_only_for_threads(self):
        with tempfile.TemporaryDirectory() as temp_dir:
            x_cookie_file = Path(temp_dir) / "x-cookies.txt"
            threads_cookie_file = Path(temp_dir) / "threads-cookies.txt"
            x_cookie_file.write_text("# Netscape HTTP Cookie File\\n", encoding="utf-8")
            threads_cookie_file.write_text("# Netscape HTTP Cookie File\\n", encoding="utf-8")
            downloader = Downloader(
                timeout_seconds=30,
                download_dir=temp_dir,
                cookies_file=str(x_cookie_file),
                threads_cookies_file=str(threads_cookie_file),
            )

            threads_options = downloader._yt_dlp_options(
                Path(temp_dir), url="https://www.threads.com/share/abc"
            )
            x_options = downloader._yt_dlp_options(
                Path(temp_dir), url="https://x.com/example/status/123"
            )
            public_options = downloader._yt_dlp_options(
                Path(temp_dir), url="https://example.com/video"
            )

            self.assertEqual(threads_options["cookiefile"], str(threads_cookie_file))
            self.assertEqual(x_options["cookiefile"], str(x_cookie_file))
            self.assertNotIn("cookiefile", public_options)

    def test_ytdlp_does_not_send_x_cookies_to_threads(self):
        with tempfile.TemporaryDirectory() as temp_dir:
            x_cookie_file = Path(temp_dir) / "x-cookies.txt"
            x_cookie_file.write_text("# Netscape HTTP Cookie File\\n", encoding="utf-8")
            downloader = Downloader(
                timeout_seconds=30,
                download_dir=temp_dir,
                cookies_file=str(x_cookie_file),
            )

            options = downloader._yt_dlp_options(
                Path(temp_dir), url="https://www.threads.com/share/abc"
            )

            self.assertNotIn("cookiefile", options)

    def test_ytdlp_options_omit_cookie_file_when_not_configured(self):
        with tempfile.TemporaryDirectory() as temp_dir:
            downloader = Downloader(timeout_seconds=30, download_dir=temp_dir)

            self.assertNotIn("cookiefile", downloader._yt_dlp_options(Path(temp_dir)))

    def test_ytdlp_options_reject_missing_cookie_file(self):
        with tempfile.TemporaryDirectory() as temp_dir:
            downloader = Downloader(
                timeout_seconds=30,
                download_dir=temp_dir,
                cookies_file=str(Path(temp_dir) / "missing.txt"),
            )

            with self.assertRaisesRegex(RuntimeError, "cookies file does not exist"):
                downloader._yt_dlp_options(
                    Path(temp_dir), url="https://x.com/example/status/123"
                )

    def test_result_parser_ignores_non_json_lines_before_worker_result(self):
        result = parse_ytdlp_worker_result(
            b"extractor log line\nprogress line\n"
            b'{"path":"/tmp/job/video.mp4","title":"X video","engine":"yt-dlp"}\n'
        )
        self.assertEqual(result["path"], "/tmp/job/video.mp4")
        self.assertEqual(result["title"], "X video")

    def test_result_parser_rejects_missing_path(self):
        with self.assertRaisesRegex(RuntimeError, "invalid result"):
            parse_ytdlp_worker_result(b'{"title":"not a media result"}')

    def test_result_parser_rejects_empty_stdout_with_diagnostic(self):
        with self.assertRaisesRegex(RuntimeError, "stdout was empty"):
            parse_ytdlp_worker_result(b"")


class YtDlpCookiePersistenceTests(unittest.TestCase):
    def test_ytdlp_uses_writable_cookie_copy_and_preserves_source(self):
        with tempfile.TemporaryDirectory() as temp_dir:
            output_dir = Path(temp_dir) / "job"
            output_dir.mkdir()
            cookie_file = Path(temp_dir) / "x-cookies.txt"
            original_contents = "# Netscape HTTP Cookie File\n.example.com\tTRUE\t/\tFALSE\t0\tsession\tsecret\n"
            cookie_file.write_text(original_contents, encoding="utf-8")
            media_file = output_dir / "video.mp4"
            seen_cookie_paths = []

            class FakeYoutubeDL:
                def __init__(self, options):
                    self.options = options

                def __enter__(self):
                    cookie_path = Path(self.options["cookiefile"])
                    seen_cookie_paths.append(cookie_path)
                    # Simulate yt-dlp's cookie save during close.
                    cookie_path.write_text("# Updated by yt-dlp\n", encoding="utf-8")
                    return self

                def __exit__(self, exc_type, exc, tb):
                    return False

                def extract_info(self, url, download):
                    media_file.write_bytes(b"video")
                    return {"title": "Restricted X video"}

            downloader = Downloader(
                timeout_seconds=30,
                download_dir=temp_dir,
                cookies_file=str(cookie_file),
            )

            with patch("downloader.yt_dlp.YoutubeDL", FakeYoutubeDL):
                result = downloader.download_with_ytdlp(
                    "https://x.com/example/status/123",
                    output_dir,
                )

            self.assertEqual(result.path, media_file)
            self.assertEqual(len(seen_cookie_paths), 1)
            self.assertNotEqual(seen_cookie_paths[0], cookie_file)
            self.assertFalse(seen_cookie_paths[0].exists())
            self.assertEqual(cookie_file.read_text(encoding="utf-8"), original_contents)
            self.assertEqual(list(output_dir.glob(".yt-dlp-cookies-*.txt")), [])

    def test_temporary_cookie_copy_is_removed_when_ytdlp_fails(self):
        with tempfile.TemporaryDirectory() as temp_dir:
            output_dir = Path(temp_dir) / "job"
            output_dir.mkdir()
            cookie_file = Path(temp_dir) / "x-cookies.txt"
            cookie_file.write_text("# Netscape HTTP Cookie File\n", encoding="utf-8")

            class FailingYoutubeDL:
                def __init__(self, options):
                    self.options = options

                def __enter__(self):
                    Path(self.options["cookiefile"]).write_text("# Updated\n", encoding="utf-8")
                    return self

                def __exit__(self, exc_type, exc, tb):
                    return False

                def extract_info(self, url, download):
                    raise RuntimeError("simulated extraction failure")

            downloader = Downloader(
                timeout_seconds=30,
                download_dir=temp_dir,
                cookies_file=str(cookie_file),
            )

            with patch("downloader.yt_dlp.YoutubeDL", FailingYoutubeDL):
                with self.assertRaisesRegex(RuntimeError, "simulated extraction failure"):
                    downloader.download_with_ytdlp(
                        "https://x.com/example/status/123",
                        output_dir,
                    )

            self.assertEqual(list(output_dir.glob(".yt-dlp-cookies-*.txt")), [])
            self.assertEqual(
                cookie_file.read_text(encoding="utf-8"),
                "# Netscape HTTP Cookie File\n",
            )


class YtDlpWorkerInvocationTests(unittest.IsolatedAsyncioTestCase):
    async def test_caller_owned_output_survives_cancel_for_stop_recovery(self):
        with tempfile.TemporaryDirectory() as temp_dir:
            root = Path(temp_dir) / "job"
            downloader = Downloader(timeout_seconds=30, download_dir=temp_dir)
            created = asyncio.Event()

            async def fake_worker(url, output_dir, progress_file=None, proxy_url=""):
                (output_dir / "finished.mp4").write_bytes(b"complete")
                created.set()
                await asyncio.Event().wait()

            with patch.object(downloader, "_run_ytdlp_worker", side_effect=fake_worker):
                task = asyncio.create_task(downloader.download("https://example.com/media", output_dir=root))
                await asyncio.wait_for(created.wait(), timeout=1)
                task.cancel()
                await asyncio.gather(task, return_exceptions=True)

            self.assertEqual((root / "finished.mp4").read_bytes(), b"complete")



    async def test_worker_payload_includes_configured_cookie_file(self):
        with tempfile.TemporaryDirectory() as temp_dir:
            output_dir = Path(temp_dir)
            cookie_file = output_dir / "x-cookies.txt"
            cookie_file.write_text("# Netscape HTTP Cookie File\\n", encoding="utf-8")
            media_file = output_dir / "video.mp4"
            media_file.write_bytes(b"video")

            downloader = Downloader(
                timeout_seconds=30,
                download_dir=temp_dir,
                cookies_file=str(cookie_file),
            )
            fake_process = type("FakeProcess", (), {"returncode": 0})()

            async def fake_create_subprocess_exec(*args, **kwargs):
                return fake_process

            sent_payload = []

            async def fake_communicate(process, timeout, operation, *, input_data=None):
                self.assertIs(process, fake_process)
                self.assertIsInstance(input_data, bytes)
                sent_payload.append(input_data)
                self.assertEqual(spawn.await_args.args[0:2], (subprocess.sys.executable, str(Path(__file__).resolve().parents[1] / "yt_dlp_worker.py")))
                self.assertEqual(json.loads(input_data)["cookies_file"], str(cookie_file))
                return (
                    json.dumps({"path": str(media_file), "title": "X video", "engine": "yt-dlp"}).encode(),
                    b"",
                )

            with (
                patch("downloader.asyncio.create_subprocess_exec", side_effect=fake_create_subprocess_exec) as spawn,
                patch("downloader.communicate_with_timeout", side_effect=fake_communicate),
            ):
                await downloader._run_ytdlp_worker("https://x.com/example/status/123", output_dir)

            payload = json.loads(sent_payload[0])
            self.assertEqual(payload["cookies_file"], str(cookie_file))


class LiveFinalizationTests(unittest.IsolatedAsyncioTestCase):
    def _job(self, output_dir: Path, quality: str) -> LiveJob:
        return LiveJob(
            job_id=f"job-{quality}",
            process=None,
            output_dir=output_dir,
            source_url="https://example.invalid/live",
            title="Test live",
            log_path=output_dir / "live.log",
            quality=quality,
        )

    async def test_original_quality_remuxes_without_reencoding(self):
        with tempfile.TemporaryDirectory() as temp_dir:
            output_dir = Path(temp_dir)
            source = output_dir / "live.ts"
            source.write_bytes(b"transport stream fixture")
            downloader = Downloader(timeout_seconds=30, download_dir=temp_dir)
            calls = []

            async def fake_spawn(*args, **kwargs):
                calls.append(args)
                Path(args[-1]).write_bytes(b"mp4 fixture")
                return type("Process", (), {"returncode": 0})()

            async def fake_communicate(process, timeout, operation):
                return b"", b""

            with (
                patch("downloader.asyncio.create_subprocess_exec", side_effect=fake_spawn),
                patch("downloader.communicate_with_timeout", side_effect=fake_communicate),
            ):
                result = await downloader.finalize_live_recording(
                    source, self._job(output_dir, "original")
                )

            self.assertIn("-c", calls[0])
            self.assertIn("copy", calls[0])
            self.assertNotIn("libx264", calls[0])
            self.assertTrue(result.path.is_file())
            self.assertFalse(source.exists())

    async def test_resized_quality_uses_fast_ultrafast_preset(self):
        with tempfile.TemporaryDirectory() as temp_dir:
            output_dir = Path(temp_dir)
            source = output_dir / "live.ts"
            source.write_bytes(b"transport stream fixture")
            downloader = Downloader(timeout_seconds=30, download_dir=temp_dir)
            calls = []

            async def fake_spawn(*args, **kwargs):
                calls.append(args)
                Path(args[-1]).write_bytes(b"mp4 fixture")
                return type("Process", (), {"returncode": 0})()

            async def fake_communicate(process, timeout, operation):
                return b"", b""

            with (
                patch("downloader.asyncio.create_subprocess_exec", side_effect=fake_spawn),
                patch("downloader.communicate_with_timeout", side_effect=fake_communicate),
            ):
                await downloader.finalize_live_recording(
                    source, self._job(output_dir, "720p")
                )

            self.assertIn("-preset", calls[0])
            self.assertIn("ultrafast", calls[0])
            self.assertIn("scale=-2:720", calls[0])

    async def test_original_quality_falls_back_to_transcode_for_incompatible_codec(self):
        with tempfile.TemporaryDirectory() as temp_dir:
            output_dir = Path(temp_dir)
            source = output_dir / "live.ts"
            source.write_bytes(b"transport stream fixture")
            downloader = Downloader(timeout_seconds=30, download_dir=temp_dir)
            calls = []

            async def fake_spawn(*args, **kwargs):
                calls.append(args)
                if len(calls) == 1:
                    Path(args[-1]).write_bytes(b"partial output")
                    return type("Process", (), {"returncode": 1})()
                Path(args[-1]).write_bytes(b"valid mp4 fixture")
                return type("Process", (), {"returncode": 0})()

            async def fake_communicate(process, timeout, operation):
                error = b"codec cannot be muxed" if process.returncode else b""
                return b"", error

            with (
                patch("downloader.asyncio.create_subprocess_exec", side_effect=fake_spawn),
                patch("downloader.communicate_with_timeout", side_effect=fake_communicate),
            ):
                result = await downloader.finalize_live_recording(
                    source, self._job(output_dir, "original")
                )

            self.assertEqual(len(calls), 2)
            self.assertIn("copy", calls[0])
            self.assertIn("libx264", calls[1])
            self.assertIn("ultrafast", calls[1])
            self.assertTrue(result.path.is_file())
            self.assertFalse(source.exists())


class DownloaderRoutingTests(unittest.TestCase):
    def test_generic_hls_is_not_live_platform_recording(self):
        self.assertFalse(Downloader.is_live_url("https://cdn.example/video/master.m3u8"))

    def test_generic_dash_is_not_live_platform_recording(self):
        self.assertFalse(Downloader.is_live_url("https://cdn.example/video/manifest.mpd?token=abc"))

    def test_chaturbate_is_live(self):
        self.assertTrue(Downloader.is_live_url("https://chaturbate.com/example-room/"))

    def test_stripchat_is_live(self):
        self.assertTrue(Downloader.is_live_url("https://stripchat.com/example-model/"))

    def test_superchatlive_routes_exact_host_to_stripchat(self):
        url = "https://superchatlive.com/example_model?ref=test"
        self.assertTrue(Downloader.is_live_url(url))
        self.assertEqual(
            Downloader._canonical_live_url(url),
            "https://stripchat.com/example_model?ref=test",
        )
        self.assertEqual(
            Downloader._canonical_live_url("https://www.superchatlive.com/example_model"),
            "https://stripchat.com/example_model",
        )
        for url in (
            "https://superchatlive.com.attacker.invalid/example_model",
            "https://notsuperchatlive.com/example_model",
        ):
            self.assertFalse(Downloader.is_live_url(url))
            self.assertEqual(Downloader._canonical_live_url(url), url)

    def test_superchatlive_uses_stripchat_resolver(self):
        with tempfile.TemporaryDirectory() as temp:
            downloader = Downloader(timeout_seconds=30, download_dir=temp)
            resolver = AsyncMock(return_value=("https://cdn.example/live.m3u8", {}, "example_model"))
            with patch.object(downloader, "_resolve_stripchat", resolver):
                stream, headers, title, engine = asyncio.run(downloader._resolve_public_stream(
                    "https://superchatlive.com/example_model"
                ))
            resolver.assert_awaited_once_with("https://stripchat.com/example_model", "")
            self.assertEqual((stream, title, engine), ("https://cdn.example/live.m3u8", "example_model", "stripchat-hls"))

    def test_lookalike_live_host_is_not_live(self):
        self.assertFalse(Downloader.is_live_url("https://chaturbate.com.attacker.invalid/room"))
        self.assertFalse(Downloader.is_live_url("https://notstripchat.com/model"))

    def test_hls_and_dash_fallback_patterns_still_match(self):
        self.assertIsNotNone(HLS_RE.search("https://cdn.example/master.m3u8?token=1"))
        self.assertIsNotNone(DASH_RE.search("https://cdn.example/manifest.mpd"))

    def test_slug_requires_exact_host_or_subdomain(self):
        self.assertEqual(
            Downloader._slug_from_url("https://www.chaturbate.com/room/", "chaturbate.com"),
            "room",
        )
        self.assertIsNone(
            Downloader._slug_from_url("https://chaturbate.com.attacker.invalid/room", "chaturbate.com")
        )
        self.assertIsNone(
            Downloader._slug_from_url("https://user@chaturbate.com/room", "chaturbate.com")
        )


class VideoSiteUrlNormalizationTests(unittest.TestCase):
    def test_mirror_domains_map_to_official_domains(self):
        cases = {
            "xhamster46.com/videos/abc-123":
                "https://xhamster.com/videos/abc-123",
            "https://in.pornhub.org/view_video.php?viewkey=xyz":
                "https://www.pornhub.com/view_video.php?viewkey=xyz",
            "https://xvideos2.es/video123/title":
                "https://www.xvideos.com/video123/title",
            "https://xhamster.desi/videos/example":
                "https://xhamster.com/videos/example",
            "https://xhamster.co.uk/videos/example":
                "https://xhamster.com/videos/example",
            "https://xvideos.com/video123/title#player":
                "https://www.xvideos.com/video123/title",
        }
        for original, expected in cases.items():
            with self.subTest(original=original):
                self.assertEqual(to_official(original), expected)

    def test_additional_sites_match_pinned_extractors(self):
        from yt_dlp.extractor.xnxx import XNXXIE
        from yt_dlp.extractor.youporn import YouPornIE
        from yt_dlp.extractor.redtube import RedTubeIE
        from yt_dlp.extractor.spankbang import SpankBangIE
        from yt_dlp.extractor.tnaflix import TNAFlixIE
        from yt_dlp.extractor.tube8 import Tube8IE

        cases = (
            ("xnxx.com", "/video-abc123/fixture", XNXXIE),
            ("youporn.com", "/watch/123456/fixture/", YouPornIE),
            ("redtube.com", "/123456", RedTubeIE),
            ("spankbang.com", "/abc12/video/fixture", SpankBangIE),
            ("tnaflix.com", "/category/fixture/video123456", TNAFlixIE),
            ("tube8.com", "/category/fixture/123456", Tube8IE),
        )
        for host, path, extractor in cases:
            with self.subTest(host=host):
                expected = "https://" + host + path + "?x=1"
                from downloader import _normalize_download_url
                original = "http://" + host + path + "?x=1#player"
                self.assertEqual(to_official(original), expected)
                worker_host = "www.xnxx.com" if host == "xnxx.com" else host
                worker_url = "https://" + worker_host + path + "?x=1"
                self.assertEqual(_normalize_download_url(original), worker_url)
                self.assertEqual(_normalize_download_url(expected), worker_url)
                self.assertTrue(extractor.suitable(worker_url))

    def test_nine_brand_normalizer_keeps_unlisted_sites_verbatim(self):
        for url in (
            "http://faphouse.com/video/fixture?x=1#player",
            "http://eporner.com/video/fixture?x=1#player",
            "  youtube.com/watch?v=abc  ",
            "https://example.invalid/path/xhamster?brand=xvideos#pornhub",
            "https://example.pornhub/path",
            "https://[broken",
            "https://",
            "",
        ):
            with self.subTest(url=url):
                self.assertEqual(to_official(url), url)

    def test_legacy_exact_host_integrations_preserved_at_download_boundary(self):
        from downloader import _normalize_download_url
        self.assertEqual(
            _normalize_download_url("http://faphouse.com/video/fixture?x=1#player"),
            "https://www.faphouse.com/video/fixture?x=1",
        )
        for host in ("eporner.com", "faphouse.com"):
            for url in (
                f"https://{host}.attacker.invalid/video/fixture",
                f"https://user:pass@{host}/video/fixture",
                f"https://embed.{host}/video/fixture",
            ):
                with self.subTest(url=url):
                    self.assertEqual(_normalize_download_url(url), url)

    def test_eporner_supported_url_forms_match_pinned_extractor(self):
        from yt_dlp.extractor.eporner import EpornerIE
        from downloader import _normalize_download_url

        for original, expected in (
            ("http://eporner.com/video-AbC123/fixture/?x=1#player",
             "https://www.eporner.com/video-AbC123/fixture/?x=1"),
            ("https://www.eporner.com/embed/AbC123", "https://www.eporner.com/embed/AbC123"),
            ("https://eporner.com/hd-porn/AbC123/fixture/", "https://www.eporner.com/hd-porn/AbC123/fixture/"),
        ):
            with self.subTest(original=original):
                self.assertEqual(to_official(original), original)
                self.assertEqual(_normalize_download_url(original), expected)
                self.assertTrue(EpornerIE.suitable(expected))

    def test_eporner_lookalikes_and_credentials_are_not_rewritten(self):
        for url in (
            "https://eporner.com.attacker.invalid/video-AbC123/",
            "https://fake-eporner.com/video-AbC123/",
            "https://eporner.org/video-AbC123/",
            "https://user:pass@eporner.com/video-AbC123/",
        ):
            with self.subTest(url=url):
                self.assertEqual(to_official(url), url)

    def test_contains_brand_matching_order_and_components(self):
        from downloader import OFFICIAL
        for brand, canonical in OFFICIAL.items():
            modified = "-_".join(brand.upper())
            original = f"  HTTP://user:pass@cdn.pre{modified}42.invalid:8443/a%20b;p=1?q=a%2Fb#fragment  "
            expected = f"https://{canonical}/a%20b;p=1?q=a%2Fb"
            with self.subTest(brand=brand):
                self.assertEqual(to_official(original), expected)
                self.assertEqual(to_official(expected), expected)
        self.assertEqual(
            to_official("https://pornhub.xvideos.xhamster.invalid/a"),
            "https://xhamster.com/a",
        )
        self.assertEqual(to_official("https://tube.invalid/a"), "https://tube.invalid/a")
        self.assertEqual(to_official("https://tube8.invalid/a"), "https://tube8.com/a")
        self.assertEqual(to_official("https://x.hamster.invalid/a"), "https://x.hamster.invalid/a")
        self.assertEqual(to_official("  youtube.com/watch?v=abc  "), "  youtube.com/watch?v=abc  ")


class LiveRecordingPreservationTests(unittest.IsolatedAsyncioTestCase):
    async def test_monitor_keeps_partial_recording_when_finalization_fails(self):
        class FinishedProcess:
            returncode = 1

            async def wait(self):
                return 1

        with tempfile.TemporaryDirectory() as temp_dir:
            output_dir = Path(temp_dir) / "live-job"
            output_dir.mkdir()
            source = output_dir / "live.ts"
            source.write_bytes(b"partial transport stream")
            job = LiveJob(
                job_id="job-preserve",
                process=FinishedProcess(),
                output_dir=output_dir,
                source_url="https://example.invalid/live",
                title="Test live",
                log_path=output_dir / "live.log",
                quality="720p",
            )
            job.stop_requested = True  # Simulate an intentional Stop Recording action.
            downloader = Downloader(timeout_seconds=30, download_dir=temp_dir)
            downloader._probe_media_duration = AsyncMock(return_value=30.0)
            downloader.finalize_live_recording = AsyncMock(
                side_effect=RuntimeError("simulated FFmpeg conversion failure")
            )

            with self.assertRaisesRegex(RuntimeError, "simulated FFmpeg"):
                await downloader.monitor_live_recording(job)

            self.assertTrue(output_dir.exists())
            self.assertTrue(source.exists())
            self.assertGreater(source.stat().st_size, 0)


    async def test_monitor_marks_finalizing_after_recorder_exits(self):
        events = []

        class FinishedProcess:
            returncode = 0

            async def wait(self):
                events.append("recorder_exited")
                return 0

        with tempfile.TemporaryDirectory() as temp_dir:
            output_dir = Path(temp_dir) / "live-job"
            output_dir.mkdir()
            source = output_dir / "live.ts"
            source.write_bytes(b"complete transport stream")
            job = LiveJob(
                job_id="job-state-transition",
                process=FinishedProcess(),
                output_dir=output_dir,
                source_url="https://example.invalid/live",
                title="Test live",
                log_path=output_dir / "live.log",
                quality="480p",
            )
            job.stop_requested = True  # Simulate an intentional Stop Recording action.
            downloader = Downloader(timeout_seconds=30, download_dir=temp_dir)
            downloader._probe_media_duration = AsyncMock(return_value=30.0)

            async def fake_finalize(media, current_job):
                events.append("ffmpeg_started")
                return None

            downloader.finalize_live_recording = AsyncMock(side_effect=fake_finalize)

            await downloader.monitor_live_recording(
                job,
                on_finalizing=lambda: events.append("finalizing_state_saved"),
            )

            self.assertEqual(
                events,
                ["recorder_exited", "finalizing_state_saved", "ffmpeg_started"],
            )
            downloader.finalize_live_recording.assert_awaited_once_with(source, job)


    async def test_intentionally_stopped_recording_below_minimum_duration_is_rejected(self):
        class ExitedProcess:
            returncode = 0

            async def wait(self):
                return 0

        with tempfile.TemporaryDirectory() as temp_dir:
            output_dir = Path(temp_dir) / "live-job"
            output_dir.mkdir()
            source = output_dir / "live.ts"
            source.write_bytes(b"short partial transport stream")
            job = LiveJob(
                job_id="job-too-short",
                process=ExitedProcess(),
                output_dir=output_dir,
                source_url="https://example.invalid/live",
                title="Test live",
                log_path=output_dir / "live.log",
                quality="480p",
                stop_requested=True,
            )
            downloader = Downloader(timeout_seconds=30, download_dir=temp_dir)
            downloader._probe_media_duration = AsyncMock(return_value=3.0)
            downloader.finalize_live_recording = AsyncMock()

            with self.assertRaisesRegex(RuntimeError, "only 3.0 seconds"):
                await downloader.monitor_live_recording(job)

            downloader.finalize_live_recording.assert_not_awaited()
            self.assertTrue(output_dir.exists())
            self.assertTrue(source.exists())


    async def test_unexpected_recorder_exit_does_not_finalize_short_clip(self):
        class ExitedProcess:
            returncode = 0

            async def wait(self):
                return 0

        with tempfile.TemporaryDirectory() as temp_dir:
            output_dir = Path(temp_dir) / "live-job"
            output_dir.mkdir()
            source = output_dir / "live.ts"
            source.write_bytes(b"short partial transport stream")
            job = LiveJob(
                job_id="job-unexpected-exit",
                process=ExitedProcess(),
                output_dir=output_dir,
                source_url="https://example.invalid/live",
                title="Test live",
                log_path=output_dir / "live.log",
                quality="480p",
            )
            downloader = Downloader(timeout_seconds=30, download_dir=temp_dir)
            downloader.finalize_live_recording = AsyncMock()

            with self.assertRaisesRegex(RuntimeError, "no verified playable duration"):
                await downloader.monitor_live_recording(job)

            downloader.finalize_live_recording.assert_not_awaited()
            self.assertTrue(output_dir.exists())
            self.assertTrue(source.exists())
            self.assertGreater(source.stat().st_size, 0)

    @unittest.skipUnless(shutil.which("ffmpeg") and shutil.which("ffprobe"), "FFmpeg tools required")
    async def test_real_early_exit_recovers_playable_partial_mp4(self):
        class ExitedProcess:
            returncode = 0
            async def wait(self):
                return 0
        with tempfile.TemporaryDirectory() as temp_dir:
            folder = Path(temp_dir)
            source = folder / "live.ts"
            subprocess.run(
                ["ffmpeg", "-v", "error", "-f", "lavfi", "-i",
                 "color=c=blue:s=64x48:r=5", "-t", "12", "-c:v", "libx264",
                 "-pix_fmt", "yuv420p", "-f", "mpegts", str(source)],
                check=True, timeout=30, capture_output=True,
            )
            job = LiveJob("fixture", ExitedProcess(), folder, "https://example.invalid/live",
                          "Test", folder / "live.log", "480p")
            downloader = Downloader(timeout_seconds=30, download_dir=temp_dir)
            result = await downloader.monitor_live_recording(job)
            self.assertTrue(job.ended_early)
            self.assertIn("partial recording", result.title)
            self.assertTrue(source.exists())
            self.assertGreaterEqual(await downloader.validate_recorded_video(result.path), 10)

    async def test_valid_early_exit_finalizes_and_labels_partial_recording(self):
        class ExitedProcess:
            returncode = 0
            async def wait(self):
                return 0
        with tempfile.TemporaryDirectory() as temp_dir:
            folder = Path(temp_dir)
            source = folder / "live.ts"
            source.write_bytes(b"retained source")
            output = folder / "recording-job.mp4"
            job = LiveJob("job", ExitedProcess(), folder, "https://example.invalid/live",
                          "Test", folder / "live.log", "480p")
            downloader = Downloader(timeout_seconds=30, download_dir=temp_dir)
            downloader._probe_media_duration = AsyncMock(return_value=1338.0)
            downloader.validate_recorded_video = AsyncMock(return_value=1338.0)
            from downloader import DownloadResult
            def finish_recording(*_args):
                output.write_bytes(b"converted video")
                return DownloadResult(output, "Test", "FFmpeg", job.source_url)

            downloader.finalize_live_recording = AsyncMock(side_effect=finish_recording)
            result = await downloader.monitor_live_recording(job)
            self.assertTrue(job.ended_early)
            self.assertIn("partial recording", result.title)
            self.assertEqual([c.args[0] for c in downloader.validate_recorded_video.await_args_list], [source, output])
            downloader.finalize_live_recording.assert_awaited_once_with(source, job)
            self.assertTrue(source.exists())

    async def test_nonzero_early_exit_rejects_unverified_output(self):
        class ExitedProcess:
            returncode = 1
            async def wait(self):
                return 1
        with tempfile.TemporaryDirectory() as temp_dir:
            folder = Path(temp_dir)
            source = folder / "live.ts"
            source.write_bytes(b"source")
            output = folder / "recording-job.mp4"
            output.write_bytes(b"invalid converted file")
            job = LiveJob("job", ExitedProcess(), folder, "https://example.invalid/live",
                          "Test", folder / "live.log", "original")
            downloader = Downloader(timeout_seconds=30, download_dir=temp_dir)
            downloader._probe_media_duration = AsyncMock(return_value=120.0)
            downloader.validate_recorded_video = AsyncMock(side_effect=[120.0, RuntimeError("invalid video")])
            from downloader import DownloadResult
            downloader.finalize_live_recording = AsyncMock(
                return_value=DownloadResult(output, "Test", "FFmpeg", job.source_url))
            with self.assertRaisesRegex(RuntimeError, "invalid video"):
                await downloader.monitor_live_recording(job)
            self.assertTrue(source.exists())

    async def test_stop_request_is_remembered_if_recorder_already_exited(self):
        class ExitedProcess:
            returncode = 0

        with tempfile.TemporaryDirectory() as temp_dir:
            downloader = Downloader(timeout_seconds=30, download_dir=temp_dir)
            job = LiveJob(
                job_id="job-late-stop",
                process=ExitedProcess(),
                output_dir=Path(temp_dir),
                source_url="https://example.invalid/live",
                title="Test live",
                log_path=Path(temp_dir) / "live.log",
                quality="480p",
            )

            await downloader.stop_live_recording(job)

            self.assertTrue(job.stop_requested)



class StripchatIdResolverTests(unittest.IsolatedAsyncioTestCase):
    async def test_non_public_or_unknown_camera_never_probes_playlists(self):
        for status in ("off", "offline", "private", None):
            with self.subTest(status=status), tempfile.TemporaryDirectory() as temp:
                downloader = Downloader(timeout_seconds=30, download_dir=temp)
                downloader._stripchat_user_id_cache["example"] = "123"

                def camera(request):
                    self.assertEqual(request.url.path, "/api/front/v2/models/123/cam")
                    return httpx.Response(200, json={
                        "user": {"user": {"status": status}},
                        "cam": {"streamName": "previous-stream"},
                    })

                client = httpx.AsyncClient(transport=httpx.MockTransport(camera))
                with patch("downloader.httpx.AsyncClient", return_value=client):
                    reason = "creator offline" if status in {"off", "offline"} else "public session unconfirmed"
                    with self.assertRaisesRegex(RuntimeError, reason):
                        await downloader._resolve_stripchat("https://stripchat.com/example")

    async def test_public_camera_missing_stream_name_uses_model_id_after_retry(self):
        for next_status, next_stream, error in (
            ("public", "verified-stream", None),
            ("public", "", None),
            ("private", "stale-stream", "public session unconfirmed"),
        ):
            with self.subTest(next_status=next_status, next_stream=next_stream), tempfile.TemporaryDirectory() as temp:
                downloader = Downloader(timeout_seconds=30, download_dir=temp)
                downloader._stripchat_user_id_cache["example"] = "123"
                calls = []

                def upstream(request):
                    calls.append(request.url.path)
                    if request.url.path == "/api/front/v2/models/123/cam":
                        first = len(calls) == 1
                        return httpx.Response(200, json={
                            "user": {"user": {"status": "public" if first else next_status}},
                            "cam": {"streamName": "" if first else next_stream},
                        })
                    self.assertIsNone(error, "No playlist allowed without verified public status")
                    self.assertIn(f"/hls/{next_stream or '123'}/", request.url.path)
                    return httpx.Response(200, text="#EXTM3U")

                client = httpx.AsyncClient(transport=httpx.MockTransport(upstream))
                with (
                    patch("downloader.httpx.AsyncClient", return_value=client),
                    patch("downloader.asyncio.sleep", new_callable=AsyncMock) as delay,
                    patch.object(downloader, "_ffprobe_hls", new=AsyncMock(return_value=True)) as probe,
                ):
                    url = "https://stripchat.com/example"
                    if error:
                        with self.assertRaisesRegex(RuntimeError, error):
                            await downloader._resolve_stripchat(url)
                        probe.assert_not_awaited()
                    else:
                        stream, _, _ = await downloader._resolve_stripchat(url)
                        self.assertIn(f"/hls/{next_stream or '123'}/", stream)
                        probe.assert_awaited_once()
                    delay.assert_awaited_once()
                    self.assertEqual(calls.count("/api/front/v2/models/123/cam"), 2)

    async def test_uses_user_id_endpoint_before_model_camera_endpoint(self):
        class FakeResponse:
            def __init__(self, payload, text="", status_code=200, url="https://stripchat.com/api"):
                self._payload = payload
                self.text = text
                self.status_code = status_code
                self.url = url

            def raise_for_status(self):
                if self.status_code >= 400:
                    request = httpx.Request("GET", self.url)
                    response = httpx.Response(self.status_code, request=request)
                    raise httpx.HTTPStatusError(
                        f"HTTP {self.status_code}", request=request, response=response
                    )

            def json(self):
                return self._payload

        class FakeClient:
            def __init__(self):
                self.calls = []

            async def __aenter__(self):
                return self

            async def __aexit__(self, exc_type, exc, tb):
                return False

            async def get(self, url, **kwargs):
                self.calls.append(url)
                if "/api/front/users/user-ids/" in url:
                    return FakeResponse({"id": 263141605}, url=url)
                if "/api/front/v2/models/263141605/cam" in url:
                    return FakeResponse(
                        {
                            "user": {"user": {"status": "public", "isLive": True}},
                            "cam": {
                                "streamName": "stream123",
                                "viewServers": {"flashphoner-hls": "hls01"},
                                "isCamAvailable": True,
                                "isCamActive": True,
                            },
                        },
                        url=url,
                    )
                if url.endswith(".m3u8"):
                    return FakeResponse({}, text="#EXTM3U\\n#EXT-X-VERSION:3", url=url)
                raise AssertionError(f"Unexpected Stripchat request: {url}")

        with tempfile.TemporaryDirectory() as temp_dir:
            downloader = Downloader(timeout_seconds=30, download_dir=temp_dir)
            fake_client = FakeClient()
            with patch("downloader.httpx.AsyncClient", return_value=fake_client):
                with patch.object(downloader, "_ffprobe_hls", new=AsyncMock(return_value=True)):
                    stream_url, headers, username = await downloader._resolve_stripchat(
                        "https://stripchat.com/example-model/"
                    )

            self.assertEqual(username, "example-model")
            self.assertIn("/hls/stream123/", stream_url)
            self.assertTrue(any("/api/front/users/user-ids/example-model" in u for u in fake_client.calls))
            self.assertTrue(any("/api/front/v2/models/263141605/cam" in u for u in fake_client.calls))
            self.assertFalse(any("/models/username/" in u for u in fake_client.calls))
            self.assertEqual(headers["Referer"], "https://stripchat.com/example-model")

if __name__ == "__main__":
    unittest.main()
