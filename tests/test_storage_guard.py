from __future__ import annotations

import unittest
from collections import namedtuple
from unittest.mock import patch

from storage_guard import StorageGuardError, require_minimum_free_space

DiskUsage = namedtuple("DiskUsage", "total used free")


class StorageGuardTests(unittest.TestCase):
    def test_allows_work_when_free_space_meets_threshold(self):
        with patch(
            "storage_guard.shutil.disk_usage",
            return_value=DiskUsage(2_000_000_000, 1_000_000_000, 600 * 1024 * 1024),
        ) as disk_usage:
            free_mb = require_minimum_free_space("/data", 512)

        self.assertAlmostEqual(free_mb, 600)
        disk_usage.assert_called_once()

    def test_rejects_work_when_free_space_is_below_threshold(self):
        with patch(
            "storage_guard.shutil.disk_usage",
            return_value=DiskUsage(2_000_000_000, 1_600_000_000, 400 * 1024 * 1024),
        ):
            with self.assertRaisesRegex(StorageGuardError, "at least 512 MB"):
                require_minimum_free_space("/data", 512)

    def test_zero_threshold_disables_disk_check(self):
        with patch("storage_guard.shutil.disk_usage") as disk_usage:
            result = require_minimum_free_space("/data", 0)

        self.assertIsNone(result)
        disk_usage.assert_not_called()

    def test_negative_threshold_also_disables_disk_check(self):
        with patch("storage_guard.shutil.disk_usage") as disk_usage:
            result = require_minimum_free_space("/data", -1)

        self.assertIsNone(result)
        disk_usage.assert_not_called()

    def test_storage_check_error_fails_closed(self):
        with patch(
            "storage_guard.shutil.disk_usage",
            side_effect=OSError("permission denied"),
        ):
            with self.assertRaisesRegex(StorageGuardError, "New jobs are paused"):
                require_minimum_free_space("/data", 512)


if __name__ == "__main__":
    unittest.main()
