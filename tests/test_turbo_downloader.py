from __future__ import annotations

import unittest
from turbo_downloader import _safe_filename, _trusted_cdn_url, is_turbo_url


class TurboDownloaderTests(unittest.TestCase):
    def test_recognizes_only_turbo_video_urls(self):
        self.assertTrue(is_turbo_url("https://turbo.cr/v/xSriQltNOYpWw"))
        self.assertTrue(is_turbo_url("https://turbo.cr/d/iLfaoVeoUnZ1h"))
        self.assertTrue(is_turbo_url("https://turbo.cr/d/iLfaoVeoUnZ1h/"))
        self.assertFalse(is_turbo_url("https://example.com/v/xSriQltNOYpWw"))
        self.assertFalse(is_turbo_url("https://turbo.cr/a/album-id"))
        self.assertFalse(is_turbo_url("https://turbo.cr/embed/iLfaoVeoUnZ1h"))
        self.assertFalse(is_turbo_url("https://turbo.cr.evil.example/v/video"))

    def test_cdn_allowlist_requires_https_and_trusted_domain(self):
        self.assertTrue(_trusted_cdn_url("https://dl100.turbocdn.st/file.mp4?token=x"))
        self.assertFalse(_trusted_cdn_url("http://dl100.turbocdn.st/file.mp4"))
        self.assertFalse(_trusted_cdn_url("https://turbocdn.st.evil.example/file.mp4"))
        self.assertFalse(_trusted_cdn_url("https://example.com/file.mp4"))

    def test_filename_is_sanitized(self):
        self.assertEqual(_safe_filename("../video.mp4", "fallback"), "_video.mp4")
        self.assertEqual(_safe_filename("", "fallback"), "fallback")


if __name__ == "__main__":
    unittest.main()
