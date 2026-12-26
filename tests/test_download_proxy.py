from __future__ import annotations

import asyncio
import os
import unittest
from pathlib import Path
from unittest.mock import AsyncMock, MagicMock, patch

from download_proxy import (
    choose_proxy_url,
    host_matches_proxy_domains,
    parse_download_proxy_domains,
    parse_download_proxy_urls,
    proxy_url_for_target,
    redact_proxy_credentials,
    redacted_proxy_url,
)

POOL = (
    "http://user:secret-one@proxy1.example.net:8080",
    "http://user:secret-two@proxy2.example.net:8080",
)
DOMAINS = ("example.com",)


class ProxyPoolParsingTests(unittest.TestCase):
    def test_empty_pool_is_disabled(self):
        self.assertEqual(parse_download_proxy_urls(""), ())
        self.assertEqual(parse_download_proxy_urls("  \n , "), ())

    def test_comma_and_newline_separated_pool(self):
        value = f"{POOL[0]}, {POOL[1]}\nhttp://user:pw@proxy3.example.net:3128"
        parsed = parse_download_proxy_urls(value)
        self.assertEqual(len(parsed), 3)
        self.assertEqual(parsed[:2], POOL)

    def test_single_url_fallback(self):
        self.assertEqual(parse_download_proxy_urls("", POOL[0]), (POOL[0],))
        # Pool variable wins over the single one.
        self.assertEqual(parse_download_proxy_urls(POOL[1], POOL[0]), (POOL[1],))

    def test_bad_scheme_rejected_without_echoing_credentials(self):
        with self.assertRaises(RuntimeError) as ctx:
            parse_download_proxy_urls("socks5://user:topsecret@proxy.example.net:1080")
        self.assertIn("entry 1", str(ctx.exception))
        self.assertNotIn("topsecret", str(ctx.exception))

    def test_missing_host_and_bad_port_rejected_by_index(self):
        with self.assertRaisesRegex(RuntimeError, "entry 2"):
            parse_download_proxy_urls(f"{POOL[0]},http:///no-host")
        with self.assertRaises(RuntimeError):
            parse_download_proxy_urls("http://user:pw@proxy.example.net:99999")

    def test_redacted_form_has_no_credentials(self):
        self.assertEqual(
            redacted_proxy_url(POOL[0]), "http://proxy1.example.net:8080"
        )
        self.assertEqual(redacted_proxy_url(""), "")

    def test_redact_credentials_from_diagnostics(self):
        text = f"failed via {POOL[0]} (user:secret-one@proxy1.example.net)"
        redacted = redact_proxy_credentials(text, POOL[0])
        self.assertNotIn("secret-one", redacted)
        self.assertIn("http://proxy1.example.net:8080", redacted)


class ProxyDomainTests(unittest.TestCase):
    def test_parse_domains_normalizes(self):
        self.assertEqual(
            parse_download_proxy_domains("Example.COM, www.Other.org."),
            ("example.com", "www.other.org"),
        )
        self.assertEqual(parse_download_proxy_domains(""), ())

    def test_invalid_domain_rejected(self):
        with self.assertRaises(RuntimeError):
            parse_download_proxy_domains("not a domain!")

    def test_exact_and_subdomain_match(self):
        self.assertTrue(host_matches_proxy_domains("example.com", DOMAINS))
        self.assertTrue(host_matches_proxy_domains("www.example.com", DOMAINS))
        self.assertTrue(host_matches_proxy_domains("a.b.example.com", DOMAINS))

    def test_lookalikes_do_not_match(self):
        self.assertFalse(host_matches_proxy_domains("evil-example.com", DOMAINS))
        self.assertFalse(host_matches_proxy_domains("example.com.evil.com", DOMAINS))
        self.assertFalse(host_matches_proxy_domains("notexample.com", DOMAINS))
        self.assertFalse(host_matches_proxy_domains("other.org", DOMAINS))
        self.assertFalse(host_matches_proxy_domains(None, DOMAINS))
        self.assertFalse(host_matches_proxy_domains("example.com", ()))


class ProxySelectionTests(unittest.TestCase):
    def test_only_matching_domains_are_proxied(self):
        self.assertIn(
            proxy_url_for_target("https://www.example.com/v/1", POOL, DOMAINS),
            POOL,
        )
        self.assertEqual(
            proxy_url_for_target("https://other.org/v/1", POOL, DOMAINS), ""
        )

    def test_empty_domains_means_direct_even_with_pool(self):
        self.assertEqual(
            proxy_url_for_target("https://example.com/v/1", POOL, ()), ""
        )
        self.assertEqual(proxy_url_for_target("https://example.com/", (), DOMAINS), "")

    def test_choose_excludes_failed_entry(self):
        for _ in range(20):
            self.assertEqual(choose_proxy_url(POOL, exclude=POOL[0]), POOL[1])
        self.assertEqual(choose_proxy_url((), exclude=POOL[0]), "")


class ProxyWiringTests(unittest.TestCase):
    def test_ytdlp_options_include_proxy_only_when_set(self):
        from downloader import Downloader

        downloader = Downloader(60, proxy_urls=POOL, proxy_domains=DOMAINS)
        with patch.object(Path, "is_file", return_value=True):
            options = downloader._yt_dlp_options(
                Path("/tmp"), url="https://example.com/v", proxy_url=POOL[0]
            )
            direct = downloader._yt_dlp_options(
                Path("/tmp"), url="https://other.org/v", proxy_url=""
            )
        self.assertEqual(options["proxy"], POOL[0])
        self.assertNotIn("proxy", direct)
        self.assertIn(downloader._proxy_for("https://example.com/v"), POOL)
        self.assertEqual(downloader._proxy_for("https://other.org/v"), "")

    def test_httpx_client_receives_proxy(self):
        import turbo_downloader

        captured = {}

        class FakeClient:
            def __init__(self, **kwargs):
                captured.update(kwargs)

            async def __aenter__(self):
                return self

            async def __aexit__(self, *exc):
                return False

            async def get(self, *args, **kwargs):
                raise RuntimeError("stop after client construction")

        async def run():
            with patch.object(turbo_downloader.httpx, "AsyncClient", FakeClient), \
                    patch.object(
                        turbo_downloader, "validate_public_http_url",
                        new=AsyncMock(),
                    ):
                with self.assertRaises(RuntimeError):
                    await turbo_downloader.download_turbo(
                        "https://turbo.cr/v/abc123",
                        Path("/tmp"),
                        1024,
                        "ua",
                        proxy_url=POOL[0],
                    )

        asyncio.run(run())
        self.assertEqual(captured.get("proxy"), POOL[0])
        self.assertFalse(captured.get("trust_env", True))

    def test_ffmpeg_live_args_include_http_proxy_before_input(self):
        from downloader import Downloader

        downloader = Downloader(60, proxy_urls=POOL, proxy_domains=DOMAINS)
        captured = {}

        async def fake_exec(*args, **kwargs):
            captured["args"] = args
            process = MagicMock()
            process.returncode = None
            return process

        async def run():
            with patch.object(
                downloader, "_resolve_public_stream",
                new=AsyncMock(return_value=(
                    "https://cdn.example.com/live.m3u8", {}, "title", "test",
                )),
            ), patch(
                "downloader.asyncio.create_subprocess_exec", side_effect=fake_exec
            ):
                await downloader.start_live_recording(
                    "https://example.com/live", proxy_url=POOL[1]
                )

        asyncio.run(run())
        args = list(captured["args"])
        self.assertIn("-http_proxy", args)
        self.assertEqual(args[args.index("-http_proxy") + 1], POOL[1])
        self.assertLess(args.index("-http_proxy"), args.index("-i"))


class ProxyConfigTests(unittest.TestCase):
    def test_settings_load_pool_and_domains(self):
        from config import load_settings

        with patch.dict(os.environ, {
            "BOT_TOKEN": "test-token",
            "ALLOWED_TELEGRAM_USER_IDS": "123456789",
            "DOWNLOAD_PROXY_URLS": f"{POOL[0]},{POOL[1]}",
            "DOWNLOAD_PROXY_DOMAINS": "example.com",
        }, clear=True):
            settings = load_settings()
        self.assertEqual(settings.download_proxy_urls, POOL)
        self.assertEqual(settings.download_proxy_domains, DOMAINS)

    def test_settings_default_to_no_proxy(self):
        from config import load_settings

        with patch.dict(os.environ, {
            "BOT_TOKEN": "test-token",
            "ALLOWED_TELEGRAM_USER_IDS": "123456789",
        }, clear=True):
            settings = load_settings()
        self.assertEqual(settings.download_proxy_urls, ())
        self.assertEqual(settings.download_proxy_domains, ())


if __name__ == "__main__":
    unittest.main()
