from __future__ import annotations

import sqlite3
from contextlib import closing
import tempfile
import time
import unittest
from pathlib import Path

from live_job_retention import prune_expired_failed_jobs
from live_job_store import LiveJobStore


class LiveJobRetentionTests(unittest.TestCase):
    def _create_job(self, store: LiveJobStore, job_id: str, output_dir: Path) -> None:
        store.create_job(
            job_id=job_id,
            chat_id=1001,
            user_id=2002,
            source_url="https://example.invalid/live",
            title="Retention test",
            quality="720p",
            output_dir=output_dir,
            log_path=output_dir / "live.log",
        )

    def _backdate(self, database: Path, job_id: str) -> None:
        old_timestamp = time.time() - 31 * 24 * 60 * 60
        with closing(sqlite3.connect(database)) as connection:
            connection.execute(
                "UPDATE live_jobs SET updated_at = ? WHERE job_id = ?",
                (old_timestamp, job_id),
            )
            connection.commit()

    def _row(self, database: Path, job_id: str):
        with closing(sqlite3.connect(database)) as connection:
            return connection.execute(
                "SELECT state, media_path, last_error FROM live_jobs WHERE job_id = ?",
                (job_id,),
            ).fetchone()

    def test_old_failed_job_artifacts_are_removed_but_history_is_retained(self):
        with tempfile.TemporaryDirectory() as temp_dir:
            root = Path(temp_dir)
            database = root / "live_jobs.sqlite3"
            output_dir = root / "utd-live-failed"
            output_dir.mkdir()
            media = output_dir / "live.ts"
            media.write_bytes(b"partial recording")
            store = LiveJobStore(database)
            self._create_job(store, "job-failed", output_dir)
            store.set_state(
                "job-failed", "failed", media_path=media, error="ffmpeg exited unexpectedly"
            )
            self._backdate(database, "job-failed")

            pruned = prune_expired_failed_jobs(store, root, retention_days=30)

            self.assertEqual(pruned, 1)
            self.assertFalse(output_dir.exists())
            self.assertEqual(
                self._row(database, "job-failed"),
                ("expired", None, "ffmpeg exited unexpectedly"),
            )

    def test_recoverable_jobs_are_never_pruned_even_when_old(self):
        with tempfile.TemporaryDirectory() as temp_dir:
            root = Path(temp_dir)
            database = root / "live_jobs.sqlite3"
            output_dir = root / "utd-live-recording"
            output_dir.mkdir()
            media = output_dir / "live.ts"
            media.write_bytes(b"active recording")
            store = LiveJobStore(database)
            self._create_job(store, "job-recording", output_dir)
            self._backdate(database, "job-recording")

            pruned = prune_expired_failed_jobs(store, root, retention_days=30)

            self.assertEqual(pruned, 0)
            self.assertTrue(media.exists())
            self.assertEqual(self._row(database, "job-recording")[0], "recording")

    def test_paths_outside_storage_root_are_refused(self):
        with tempfile.TemporaryDirectory() as root_dir, tempfile.TemporaryDirectory() as outside_dir:
            root = Path(root_dir)
            database = root / "live_jobs.sqlite3"
            output_dir = Path(outside_dir) / "utd-live-outside"
            output_dir.mkdir()
            media = output_dir / "live.ts"
            media.write_bytes(b"keep outside data")
            store = LiveJobStore(database)
            self._create_job(store, "job-outside", output_dir)
            store.set_state("job-outside", "failed", error="diagnostic")
            self._backdate(database, "job-outside")

            pruned = prune_expired_failed_jobs(store, root, retention_days=30)

            self.assertEqual(pruned, 0)
            self.assertTrue(media.exists())
            self.assertEqual(self._row(database, "job-outside")[0], "failed")

    def test_symlinked_output_directory_is_refused(self):
        with tempfile.TemporaryDirectory() as root_dir, tempfile.TemporaryDirectory() as outside_dir:
            root = Path(root_dir)
            database = root / "live_jobs.sqlite3"
            outside = Path(outside_dir) / "utd-live-outside"
            outside.mkdir()
            media = outside / "live.ts"
            media.write_bytes(b"keep symlink target")
            link = root / "utd-live-link"
            link.symlink_to(outside, target_is_directory=True)
            store = LiveJobStore(database)
            self._create_job(store, "job-symlink", link)
            store.set_state("job-symlink", "failed", error="diagnostic")
            self._backdate(database, "job-symlink")

            pruned = prune_expired_failed_jobs(store, root, retention_days=30)

            self.assertEqual(pruned, 0)
            self.assertTrue(link.is_symlink())
            self.assertTrue(media.exists())
            self.assertEqual(self._row(database, "job-symlink")[0], "failed")

    def test_zero_retention_disables_cleanup(self):
        with tempfile.TemporaryDirectory() as temp_dir:
            root = Path(temp_dir)
            database = root / "live_jobs.sqlite3"
            output_dir = root / "utd-live-disabled"
            output_dir.mkdir()
            media = output_dir / "live.ts"
            media.write_bytes(b"keep disabled data")
            store = LiveJobStore(database)
            self._create_job(store, "job-disabled", output_dir)
            store.set_state("job-disabled", "failed", error="diagnostic")
            self._backdate(database, "job-disabled")

            pruned = prune_expired_failed_jobs(store, root, retention_days=0)

            self.assertEqual(pruned, 0)
            self.assertTrue(media.exists())
            self.assertEqual(self._row(database, "job-disabled")[0], "failed")


if __name__ == "__main__":
    unittest.main()
