from __future__ import annotations

import os
import unittest
from unittest.mock import patch

from gofile_resolver import _content_id, _node_process_environment, _safe_filename, _unique_filename, _wt


class GofileHelpersTests(unittest.TestCase):
    def test_extracts_content_id(self):
        self.assertEqual(_content_id("https://gofile.io/d/abc123?foo=bar"), "abc123")

    def test_rejects_invalid_content_link(self):
        with self.assertRaises(RuntimeError):
            _content_id("https://gofile.io/file/abc123")

    def test_website_token_changes_with_window_and_token(self):
        first = _wt("agent", "token", 10, "en-US", "salt")
        self.assertEqual(first, _wt("agent", "token", 10, "en-US", "salt"))
        self.assertNotEqual(first, _wt("agent", "token", 11, "en-US", "salt"))
        self.assertNotEqual(first, _wt("agent", "other", 10, "en-US", "salt"))

    def test_filename_is_sanitized_and_deduplicated(self):
        used: set[str] = set()
        self.assertEqual(_safe_filename("../name.mp4"), "_name.mp4")
        self.assertEqual(_unique_filename("same.mp4", used, 1), "same.mp4")
        self.assertEqual(_unique_filename("SAME.MP4", used, 2), "SAME-2.MP4")


class GoFileHelperEnvironmentTests(unittest.TestCase):
    def test_node_helper_receives_no_application_secrets(self):
        with patch.dict(
            os.environ,
            {
                "PATH": "/safe/bin",
                "HOME": "/private/home",
                "BOT_TOKEN": "bot-secret",
                "OCI_TENANCY_OCID": "oci-secret",
                "X_COOKIES_FILE": "/private/cookies.txt",
            },
            clear=True,
        ):
            child_env = _node_process_environment()

        self.assertEqual(child_env.get("PATH"), "/safe/bin")
        self.assertNotIn("HOME", child_env)
        self.assertNotIn("BOT_TOKEN", child_env)
        self.assertNotIn("OCI_TENANCY_OCID", child_env)
        self.assertNotIn("X_COOKIES_FILE", child_env)

if __name__ == "__main__":
    unittest.main()
