from __future__ import annotations

import sqlite3
import tempfile
import unittest
from pathlib import Path

from live_job_store import LiveJobStore


class LiveJobStoreTests(unittest.TestCase):
    def test_job_is_durable_and_recoverable_after_reopening_database(self):
        with tempfile.TemporaryDirectory() as temp_dir:
            database = Path(temp_dir) / "jobs.sqlite3"
            store = LiveJobStore(database)
            store.create_job(
                job_id="job-123",
                chat_id=1001,
                user_id=2002,
                source_url="https://example.invalid/live",
                title="Test live",
                quality="720p",
                output_dir=Path(temp_dir) / "job-123",
                log_path=Path(temp_dir) / "job-123" / "live.log",
            )

            reopened = LiveJobStore(database)
            jobs = reopened.get_recoverable()
            self.assertEqual(len(jobs), 1)
            self.assertEqual(jobs[0]["job_id"], "job-123")
            self.assertEqual(jobs[0]["chat_id"], 1001)
            self.assertEqual(jobs[0]["state"], "recording")

    def test_upload_claim_is_atomic_and_claimed_job_is_recoverable_after_restart(self):
        with tempfile.TemporaryDirectory() as temp_dir:
            database = Path(temp_dir) / "jobs.sqlite3"
            media = Path(temp_dir) / "recording.mp4"
            media.write_bytes(b"fake")
            store = LiveJobStore(database)
            store.create_job(
                job_id="job-claim",
                chat_id=1001,
                user_id=2002,
                source_url="https://example.invalid/live",
                title="Test live",
                quality="720p",
                output_dir=temp_dir,
                log_path=Path(temp_dir) / "live.log",
            )
            store.set_state("job-claim", "upload_pending", media_path=media)

            self.assertTrue(store.claim_upload("job-claim", media))
            self.assertFalse(store.claim_upload("job-claim", media))
            self.assertEqual(store.get_pending_uploads(), [])
            self.assertEqual(store.get_job("job-claim")["upload_attempts"], 1)

            reopened = LiveJobStore(database)
            recovered = reopened.get_recoverable()
            self.assertEqual(len(recovered), 1)
            self.assertEqual(recovered[0]["state"], "uploading")
            self.assertEqual(recovered[0]["upload_attempts"], 1)

    def test_existing_database_is_migrated_with_zero_upload_attempts(self):
        with tempfile.TemporaryDirectory() as temp_dir:
            database = Path(temp_dir) / "legacy-jobs.sqlite3"
            with sqlite3.connect(database) as connection:
                connection.execute(
                    """
                    CREATE TABLE live_jobs (
                        job_id TEXT PRIMARY KEY,
                        chat_id INTEGER NOT NULL,
                        user_id INTEGER NOT NULL,
                        source_url TEXT NOT NULL,
                        title TEXT NOT NULL,
                        quality TEXT NOT NULL,
                        output_dir TEXT NOT NULL,
                        log_path TEXT NOT NULL,
                        media_path TEXT,
                        state TEXT NOT NULL,
                        last_error TEXT,
                        created_at REAL NOT NULL,
                        updated_at REAL NOT NULL
                    )
                    """
                )
                connection.execute(
                    """
                    INSERT INTO live_jobs (
                        job_id, chat_id, user_id, source_url, title, quality,
                        output_dir, log_path, state, created_at, updated_at
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, 'upload_pending', 1, 1)
                    """,
                    (
                        "legacy-job",
                        1001,
                        2002,
                        "https://example.invalid/live",
                        "Legacy job",
                        "original",
                        temp_dir,
                        str(Path(temp_dir) / "live.log"),
                    ),
                )

            migrated = LiveJobStore(database)
            record = migrated.get_job("legacy-job")

            self.assertIsNotNone(record)
            self.assertEqual(record["state"], "upload_pending")
            self.assertEqual(record["upload_attempts"], 0)

    def test_upload_pending_job_keeps_media_path_for_retry(self):
        with tempfile.TemporaryDirectory() as temp_dir:
            database = Path(temp_dir) / "jobs.sqlite3"
            media = Path(temp_dir) / "recording.mp4"
            media.write_bytes(b"fake")
            store = LiveJobStore(database)
            store.create_job(
                job_id="job-456",
                chat_id=1001,
                user_id=2002,
                source_url="https://example.invalid/live",
                title="Test live",
                quality="original",
                output_dir=temp_dir,
                log_path=Path(temp_dir) / "live.log",
            )
            store.set_state("job-456", "upload_pending", media_path=media, error="network down")

            pending = store.get_pending_uploads()
            self.assertEqual(len(pending), 1)
            self.assertEqual(pending[0]["media_path"], str(media))
            self.assertEqual(pending[0]["last_error"], "network down")

            store.set_state("job-456", "completed", media_path=media)
            self.assertEqual(store.get_pending_uploads(), [])
            self.assertEqual(store.get_recoverable(), [])


if __name__ == "__main__":
    unittest.main()
