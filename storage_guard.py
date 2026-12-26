from __future__ import annotations

import shutil
from pathlib import Path

BYTES_PER_MB = 1024 * 1024


class StorageGuardError(RuntimeError):
    """Raised when a new job cannot safely start because storage is unavailable."""


def require_minimum_free_space(storage_path: str | Path, minimum_free_mb: int) -> float | None:
    """Require a minimum free-space reserve before admitting a new job.

    A threshold of zero disables the guard. This check is intentionally only
    an admission check: it does not interrupt jobs that are already running or
    block startup recovery of previously persisted jobs.
    """
    if minimum_free_mb <= 0:
        return None

    path = Path(storage_path).expanduser()
    try:
        free_bytes = shutil.disk_usage(path).free
    except OSError as exc:
        raise StorageGuardError(
            f"Could not check free storage space at {path}. New jobs are paused for safety."
        ) from exc

    free_mb = free_bytes / BYTES_PER_MB
    required_bytes = minimum_free_mb * BYTES_PER_MB
    if free_bytes < required_bytes:
        raise StorageGuardError(
            f"Only {free_mb:.0f} MB of storage is free; at least {minimum_free_mb} MB "
            "must remain available before starting a new download or live recording. "
            "Please try again after freeing storage space."
        )

    return free_mb
