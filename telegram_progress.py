"""Best-effort Telegram progress edits; never queue stale animation frames."""
from __future__ import annotations

import logging
import time

from telegram.error import RetryAfter

logger = logging.getLogger(__name__)


class ProgressEditLimiter:
    """One shared gate for nonessential edits in the bot's asyncio event loop.

    No background retry task or sleeping network lock is used. A skipped edit
    is replaced by a fresh status on the next tick. Critical commands and
    media delivery retain their existing behavior.
    """

    def __init__(self, *, min_interval=1.0, clock=None):
        self.min_interval = min_interval
        self.clock = clock or time.monotonic
        self.next_allowed = 0.0
        self.cooldown_until = 0.0
        self.in_flight = False

    async def try_edit(self, status, *args, **kwargs):
        now = self.clock()
        if self.in_flight or now < max(self.next_allowed, self.cooldown_until):
            return False
        # No await between checking and claiming: callers share one event loop.
        self.in_flight = True
        self.next_allowed = now + self.min_interval
        try:
            await status.edit_text(*args, **kwargs)
            return True
        except RetryAfter as exc:
            retry = exc.retry_after
            seconds = retry.total_seconds() if hasattr(retry, "total_seconds") else float(retry)
            seconds = max(0.0, seconds) + 1.0
            self.cooldown_until = max(self.cooldown_until, self.clock() + seconds)
            logger.warning("Telegram progress updates paused for %.0f seconds (flood control)", seconds)
            return False
        finally:
            self.in_flight = False
