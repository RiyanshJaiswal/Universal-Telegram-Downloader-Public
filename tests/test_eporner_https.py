from unittest import TestCase
from unittest.mock import patch

import yt_dlp
from yt_dlp.extractor.common import InfoExtractor


class EpornerHttpsPluginTests(TestCase):
    def test_plugin_is_discovered_and_upgrades_only_legacy_endpoint(self):
        with yt_dlp.YoutubeDL({"quiet": True, "no_warnings": True}) as ydl:
            extractor = ydl.get_info_extractor("Eporner")
            self.assertEqual(extractor.PLUGIN_NAME, "utd_https")
            with patch.object(InfoExtractor, "_download_json", return_value={"available": False}) as request:
                result = extractor._download_json(
                    "http://www.eporner.com/xhr/video/fixture",
                    "fixture",
                    query={"device": "generic"},
                )
                self.assertEqual(result, {"available": False})
                request.assert_called_once_with(
                    "https://www.eporner.com/xhr/video/fixture",
                    "fixture",
                    query={"device": "generic"},
                )

    def test_other_urls_and_errors_are_unchanged(self):
        with yt_dlp.YoutubeDL({"quiet": True, "no_warnings": True}) as ydl:
            extractor = ydl.get_info_extractor("Eporner")
            with patch.object(InfoExtractor, "_download_json", side_effect=ValueError("fixture error")) as request:
                for url in (
                    "https://www.eporner.com/xhr/video/fixture",
                    "http://www.eporner.com/other",
                    "http://www.eporner.com.attacker.invalid/xhr/video/fixture",
                ):
                    with self.subTest(url=url):
                        with self.assertRaisesRegex(ValueError, "fixture error"):
                            extractor._download_json(url, "fixture")
                        request.assert_called_with(url, "fixture")
