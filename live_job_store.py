from __future__ import annotations

import sqlite3
from contextlib import closing
import time
from pathlib import Path
from typing import Any


class LiveJobStore:
    """Small durable state store for live recordings.

    Keep this database on the same persistent mount as the recording files.
    Each method opens its own connection so async handlers never share a
    sqlite3 connection across tasks.
    """

    RECOVERABLE_STATES = ("recording", "finalizing", "upload_pending", "uploading")

    def __init__(self, database_path: str | Path) -> None:
        self.database_path = Path(database_path).expanduser()
        self.database_path.parent.mkdir(parents=True, exist_ok=True)
        self._initialize()

    def _connect(self) -> sqlite3.Connection:
        connection = sqlite3.connect(self.database_path, timeout=30)
        connection.row_factory = sqlite3.Row
        connection.execute("PRAGMA busy_timeout = 30000")
        connection.execute("PRAGMA synchronous = FULL")
        return connection

    def _initialize(self) -> None:
        with closing(self._connect()) as connection, connection:
            connection.execute("PRAGMA journal_mode = WAL")
            connection.execute(
                """
                CREATE TABLE IF NOT EXISTS live_jobs (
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
                    updated_at REAL NOT NULL,
                    upload_attempts INTEGER NOT NULL DEFAULT 0
                )
                """
            )
            # Migrate databases created before upload retry tracking was added.
            columns = {
                str(row["name"])
                for row in connection.execute("PRAGMA table_info(live_jobs)").fetchall()
            }
            if "upload_attempts" not in columns:
                connection.execute(
                    "ALTER TABLE live_jobs ADD COLUMN upload_attempts INTEGER NOT NULL DEFAULT 0"
                )
            if "media_bytes" not in columns:
                connection.execute("ALTER TABLE live_jobs ADD COLUMN media_bytes INTEGER")
            if "duration_seconds" not in columns:
                connection.execute("ALTER TABLE live_jobs ADD COLUMN duration_seconds REAL")
            connection.execute(
                "CREATE INDEX IF NOT EXISTS idx_live_jobs_owner_created ON live_jobs(user_id, created_at)"
            )
            connection.execute(
                "CREATE TABLE IF NOT EXISTS schedule_expiry_reminders "
                "(schedule_id TEXT PRIMARY KEY, expires REAL NOT NULL)"
            )
            connection.execute(
                "CREATE INDEX IF NOT EXISTS idx_live_jobs_state ON live_jobs(state)"
            )
            connection.execute(
                "CREATE INDEX IF NOT EXISTS idx_live_jobs_state_updated_at ON live_jobs(state, updated_at)"
            )

    def create_job(
        self,
        *,
        job_id: str,
        chat_id: int,
        user_id: int,
        source_url: str,
        title: str,
        quality: str,
        output_dir: str | Path,
        log_path: str | Path,
    ) -> None:
        now = time.time()
        with closing(self._connect()) as connection, connection:
            connection.execute(
                """
                INSERT INTO live_jobs (
                    job_id, chat_id, user_id, source_url, title, quality,
                    output_dir, log_path, state, created_at, updated_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, 'recording', ?, ?)
                """,
                (
                    job_id,
                    int(chat_id),
                    int(user_id),
                    source_url,
                    title,
                    quality,
                    str(output_dir),
                    str(log_path),
                    now,
                    now,
                ),
            )

    def set_state(
        self,
        job_id: str,
        state: str,
        *,
        media_path: str | Path | None = None,
        error: str | None = None,
    ) -> None:
        now = time.time()
        with closing(self._connect()) as connection, connection:
            if media_path is None:
                connection.execute(
                    """
                    UPDATE live_jobs
                    SET state = ?, last_error = ?, updated_at = ?
                    WHERE job_id = ?
                    """,
                    (state, error, now, job_id),
                )
            else:
                connection.execute(
                    """
                    UPDATE live_jobs
                    SET state = ?, media_path = ?, last_error = ?, updated_at = ?
                    WHERE job_id = ?
                    """,
                    (state, str(media_path), error, now, job_id),
                )

    def claim_upload(self, job_id: str, media_path: str | Path) -> bool:
        """Atomically claim a pending upload so retry workers cannot duplicate it."""
        now = time.time()
        with closing(self._connect()) as connection, connection:
            cursor = connection.execute(
                """
                UPDATE live_jobs
                SET state = 'uploading',
                    media_path = ?,
                    last_error = NULL,
                    upload_attempts = upload_attempts + 1,
                    updated_at = ?
                WHERE job_id = ? AND state = 'upload_pending'
                """,
                (str(media_path), now, job_id),
            )
            return cursor.rowcount == 1

    def get_job(self, job_id: str) -> dict[str, Any] | None:
        """Read the latest durable state for one live job."""
        with closing(self._connect()) as connection, connection:
            row = connection.execute(
                "SELECT * FROM live_jobs WHERE job_id = ?",
                (job_id,),
            ).fetchone()
        return dict(row) if row is not None else None

    def get_recoverable(self) -> list[dict[str, Any]]:
        placeholders = ",".join("?" for _ in self.RECOVERABLE_STATES)
        with closing(self._connect()) as connection, connection:
            rows = connection.execute(
                f"""
                SELECT * FROM live_jobs
                WHERE state IN ({placeholders})
                ORDER BY created_at ASC
                """,
                self.RECOVERABLE_STATES,
            ).fetchall()
        return [dict(row) for row in rows]

    def get_failed_for_owner(self, owner: int) -> list[dict[str, Any]]:
        with closing(self._connect()) as connection, connection:
            rows = connection.execute(
                "SELECT * FROM live_jobs WHERE state = 'failed' AND user_id = ? "
                "ORDER BY updated_at DESC LIMIT 100", (int(owner),)
            ).fetchall()
        return [dict(row) for row in rows]

    def claim_failed_recovery(self, job_id: str, owner: int) -> bool:
        """An explicit retry resets the exhausted attempt budget once claimed."""
        with closing(self._connect()) as connection, connection:
            cursor = connection.execute(
                "UPDATE live_jobs SET state = 'finalizing', upload_attempts = 0, "
                "updated_at = ?, last_error = NULL WHERE job_id = ? AND user_id = ? AND state = 'failed'",
                (time.time(), job_id, int(owner)),
            )
            return cursor.rowcount == 1

    def get_failed_before(self, cutoff_time: float) -> list[dict[str, Any]]:
        """Return terminal failed jobs older than the retention cutoff."""
        with closing(self._connect()) as connection, connection:
            rows = connection.execute(
                """
                SELECT * FROM live_jobs
                WHERE state = 'failed' AND updated_at < ?
                ORDER BY updated_at ASC
                """,
                (cutoff_time,),
            ).fetchall()
        return [dict(row) for row in rows]

    def mark_expired(self, job_id: str, cutoff_time: float) -> bool:
        """Mark a still-old failed job expired while retaining its error history."""
        now = time.time()
        with closing(self._connect()) as connection, connection:
            cursor = connection.execute(
                """
                UPDATE live_jobs
                SET state = 'expired', media_path = NULL, updated_at = ?
                WHERE job_id = ? AND state = 'failed' AND updated_at < ?
                """,
                (now, job_id, cutoff_time),
            )
            return cursor.rowcount == 1

    def get_pending_uploads(self) -> list[dict[str, Any]]:
        with closing(self._connect()) as connection, connection:
            rows = connection.execute(
                """
                SELECT * FROM live_jobs
                WHERE state = 'upload_pending'
                ORDER BY updated_at ASC
                """
            ).fetchall()
        return [dict(row) for row in rows]

    def record_media_metadata(self, job_id: str, media_bytes: int | None, duration_seconds: float | None) -> None:
        with closing(self._connect()) as connection, connection:
            connection.execute(
                "UPDATE live_jobs SET media_bytes = COALESCE(?, media_bytes), "
                "duration_seconds = COALESCE(?, duration_seconds) WHERE job_id = ?",
                (media_bytes, duration_seconds, job_id),
            )

    def get_history_for_owner(self, owner: int, limit: int = 10, offset: int = 0) -> list[dict[str, Any]]:
        with closing(self._connect()) as connection:
            rows = connection.execute(
                "SELECT job_id, source_url, title, quality, state, created_at, updated_at, "
                "upload_attempts, media_bytes, duration_seconds FROM live_jobs WHERE user_id = ? "
                "ORDER BY created_at DESC, job_id DESC LIMIT ? OFFSET ?",
                (int(owner), max(1, min(101, int(limit))), max(0, int(offset))),
            ).fetchall()
        return [dict(row) for row in rows]

    def expiry_reminder_sent(self, schedule_id: str, expires: float) -> bool:
        with closing(self._connect()) as connection:
            row = connection.execute(
                "SELECT 1 FROM schedule_expiry_reminders WHERE schedule_id = ? AND expires = ?",
                (schedule_id, expires),
            ).fetchone()
        return row is not None

    def mark_expiry_reminded(self, schedule_id: str, expires: float) -> None:
        with closing(self._connect()) as connection, connection:
            connection.execute("DELETE FROM schedule_expiry_reminders WHERE expires <= ?", (time.time(),))
            connection.execute(
                "INSERT INTO schedule_expiry_reminders(schedule_id, expires) VALUES (?, ?) "
                "ON CONFLICT(schedule_id) DO UPDATE SET expires = excluded.expires",
                (schedule_id, expires),
            )
