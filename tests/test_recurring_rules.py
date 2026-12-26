from __future__ import annotations

import tempfile
import unittest
from pathlib import Path

from recurring_rules import RecurringRules, MAX_PERMISSION_SECONDS, MAX_SESSION_SECONDS


class RecurringRuleTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.path = Path(self.tmp.name) / "recurring.json"
        self.now = 1000.0
        self.rules = RecurringRules(self.path, lambda: self.now)
        self.rules.register_authorized_source("owned_feed", 1, "480p", self.now + MAX_PERMISSION_SECONDS)

    def test_new_session_after_verified_finish(self):
        self.assertTrue(self.rules.source_online("owned_feed", "session_one"))
        self.assertFalse(self.rules.source_online("owned_feed", "session_one"))
        self.assertFalse(self.rules.session_finished("owned_feed", "unrelated", verified_settled=True))
        self.assertTrue(self.rules.session_finished("owned_feed", "session_one", verified_settled=True))
        self.assertFalse(self.rules.source_online("owned_feed", "session_one"))
        self.assertTrue(self.rules.source_online("owned_feed", "session_two"))

    def test_owner_isolation_and_pause(self):
        with self.assertRaises(ValueError):
            self.rules.pause(2, "owned_feed")
        self.assertEqual(self.rules.list_for_owner(2), {})
        self.rules.pause(1, "owned_feed")
        self.assertFalse(self.rules.source_online("owned_feed", "session_one"))
        self.rules.resume(1, "owned_feed")
        self.assertTrue(self.rules.source_online("owned_feed", "session_one"))

    def test_unknown_and_unapproved_urls_rejected(self):
        self.assertFalse(self.rules.source_online("unregistered", "session_one"))
        with self.assertRaises(ValueError):
            self.rules.register_authorized_source("https://example.invalid/profile", 1, "480p", self.now + 60)
        with self.assertRaises(ValueError):
            self.rules.register_authorized_source("expired", 1, "480p", self.now - 1)
        with self.assertRaises(ValueError):
            self.rules.register_authorized_source("too_long", 1, "480p", self.now + MAX_PERMISSION_SECONDS + 1)
        with self.assertRaises(ValueError):
            self.rules.register_authorized_source("owned_feed", 1, "480p", self.now + 60)

    def test_expiry_and_session_cap(self):
        self.assertTrue(self.rules.source_online("owned_feed", "session_one"))
        self.assertFalse(self.rules.stop_due("owned_feed"))
        self.now += MAX_SESSION_SECONDS
        self.assertTrue(self.rules.stop_due("owned_feed"))
        self.rules.session_finished("owned_feed", "session_one", verified_settled=True)
        self.now = 1000.0 + MAX_PERMISSION_SECONDS
        self.assertFalse(self.rules.source_online("owned_feed", "session_two"))
        self.assertEqual(self.rules.rows["owned_feed"]["state"], "expired")

    def test_restart_requires_recovery_and_does_not_duplicate(self):
        self.rules.source_online("owned_feed", "session_one")
        restored = RecurringRules(self.path, lambda: self.now)
        restored.restore()
        self.assertEqual(restored.rows["owned_feed"]["state"], "recovery")
        self.assertFalse(restored.source_online("owned_feed", "session_two"))
        self.assertTrue(restored.session_finished("owned_feed", "session_one", verified_settled=True))
        self.assertTrue(restored.source_online("owned_feed", "session_two"))

    def test_failed_delivery_requires_recovery(self):
        self.rules.source_online("owned_feed", "session_one")
        self.rules.session_finished("owned_feed", "session_one", verified_settled=False)
        self.assertEqual(self.rules.rows["owned_feed"]["state"], "recovery")
        self.assertFalse(self.rules.source_online("owned_feed", "session_two"))
        with self.assertRaises(ValueError):
            self.rules.remove(1, "owned_feed")

    def test_remove_and_persist(self):
        self.rules.remove(1, "owned_feed")
        restored = RecurringRules(self.path, lambda: self.now)
        restored.restore()
        self.assertEqual(restored.rows, {})

    def test_save_failure_rolls_back_rule_state(self):
        from unittest.mock import patch
        with patch.object(self.rules, "_save", side_effect=OSError("disk full")):
            with self.assertRaises(OSError):
                self.rules.source_online("owned_feed", "session_one")
        self.assertEqual(self.rules.rows["owned_feed"]["state"], "waiting")


if __name__ == "__main__":
    unittest.main()
