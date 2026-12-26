from __future__ import annotations

import logging
import shutil
import time
from pathlib import Path

from live_job_store import LiveJobStore

logger = logging.getLogger(__name__)


def prune_expired_failed_jobs(
    store: LiveJobStore,
    storage_root: str | Path,
    retention_days: int,
) -> int:
    """Delete old failed-job artifacts without touching recoverable jobs.

    Only directories recorded for jobs in the terminal failed state are
    eligible. The resolved directory must be a child of the configured storage
    root; symlinks and paths outside that root are refused. The SQLite row is
    retained as an expired audit record after its artifacts are removed.
    A retention value of zero disables pruning.
    """
    if retention_days <= 0:
        return 0

    root = Path(storage_root).expanduser().resolve()
    cutoff = time.time() - retention_days * 24 * 60 * 60
    pruned = 0

    for record in store.get_failed_before(cutoff):
        job_id = str(record["job_id"])
        output_dir = Path(record["output_dir"]).expanduser()

        try:
            if output_dir.is_symlink():
                logger.warning(
                    "Refusing to prune failed live job %s: output directory is a symlink",
                    job_id,
                )
                continue

            resolved_dir = output_dir.resolve()
            try:
                resolved_dir.relative_to(root)
            except ValueError:
                logger.error(
                    "Refusing to prune failed live job %s: output directory is outside %s",
                    job_id,
                    root,
                )
                continue

            if resolved_dir == root:
                logger.error(
                    "Refusing to prune failed live job %s: output directory equals storage root",
                    job_id,
                )
                continue

            if resolved_dir.exists():
                if not resolved_dir.is_dir():
                    logger.warning(
                        "Refusing to prune failed live job %s: output path is not a directory",
                        job_id,
                    )
                    continue
                shutil.rmtree(resolved_dir)

            if store.mark_expired(job_id, cutoff):
                pruned += 1
                logger.info(
                    "Pruned failed live job %s after %s days; SQLite history retained",
                    job_id,
                    retention_days,
                )
        except Exception:
            # Keep the row in failed state so pruning can be retried next startup.
            logger.exception("Could not prune expired failed live job %s", job_id)

    return pruned
