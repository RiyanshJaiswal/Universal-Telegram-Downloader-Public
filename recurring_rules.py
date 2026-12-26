"""Opt-in recurring recording rule lifecycle; no site polling or recorder I/O.

A future trusted broadcaster adapter must authenticate source events and
supply the recorded source's authorization. Telegram URL submissions are
not source authorization. This module is deliberately not wired to the bot.
"""
from __future__ import annotations

import json
import os
import re
import time
from pathlib import Path
from typing import Callable

MAX_RULES = 20
MAX_PERMISSION_SECONDS = 30 * 24 * 3600
MAX_SESSION_SECONDS = 12 * 3600
QUALITIES = frozenset({"480p", "720p", "1080p", "original"})
_SOURCE_ID = re.compile(r"[a-zA-Z0-9_-]{1,64}\Z")


class RecurringRules:
    """Durable rule state. Only trusted adapters may call source methods.

    All methods are synchronous, intended for one event loop. No background
    tasks, HTTP requests, media capture, or access to existing schedules.
    """
    def __init__(self, path: Path, clock: Callable[[], float] = time.time):
        self.path = Path(path)
        self.clock = clock
        self.rows: dict[str, dict] = {}

    def _save(self):
        self.path.parent.mkdir(parents=True, exist_ok=True)
        tmp = self.path.with_suffix(".tmp")
        fd = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
        with os.fdopen(fd, "w", encoding="utf-8") as handle:
            json.dump(self.rows, handle, allow_nan=False)
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(tmp, self.path)

    def _commit(self, source_id, row):
        previous = self.rows.get(source_id)
        if row is None:
            self.rows.pop(source_id, None)
        else:
            self.rows[source_id] = row
        try:
            self._save()
        except Exception:
            if previous is None:
                self.rows.pop(source_id, None)
            else:
                self.rows[source_id] = previous
            raise

    def restore(self):
        if not self.path.exists():
            return
        data = json.loads(self.path.read_text(encoding="utf-8"))
        if not isinstance(data, dict) or len(data) > MAX_RULES:
            raise ValueError("Invalid recurring-rule store")
        # Never resume a possibly interrupted active session blindly.
        # A later adapter must reconcile it with durable media recovery.
        for source_id, row in data.items():
            if (not _SOURCE_ID.fullmatch(source_id) or not isinstance(row, dict)
                    or row.get("state") not in {"waiting", "active", "paused", "recovery", "expired"}
                    or row.get("quality") not in QUALITIES
                    or type(row.get("owner")) is not int
                    or type(row.get("authorized_until")) not in {int, float}):
                raise ValueError("Invalid recurring rule")
            if row["state"] == "active":
                row["state"] = "recovery"
            elif row["authorized_until"] <= self.clock():
                row["state"] = "expired"
        self.rows = data
        self._save()

    def register_authorized_source(self, source_id, owner, quality, authorized_until):
        """Provision an opaque source ID after verified broadcaster opt-in.

        A caller must verify that opt-in outside this state store. Never accept
        a raw profile URL or infer consent from public visibility.
        """
        now = self.clock()
        if (not isinstance(source_id, str) or not _SOURCE_ID.fullmatch(source_id)
                or type(owner) is not int or owner <= 0 or quality not in QUALITIES
                or type(authorized_until) not in {int, float}
                or not now < authorized_until <= now + MAX_PERMISSION_SECONDS):
            raise ValueError("Invalid source authorization or quality")
        if source_id in self.rows:
            raise ValueError("Source is already registered")
        if len(self.rows) >= MAX_RULES:
            raise ValueError("Recurring rule limit reached")
        self._commit(source_id, {
            "owner": owner, "quality": quality, "authorized_until": authorized_until,
            "state": "waiting", "session_id": None, "started_at": None,
        })

    def list_for_owner(self, owner):
        return {key: dict(row) for key, row in self.rows.items() if row["owner"] == owner}

    def _owned(self, owner, source_id):
        row = self.rows.get(source_id)
        if row is None or row["owner"] != owner:
            raise ValueError("Recurring source not found")
        return row

    def pause(self, owner, source_id):
        row = self._owned(owner, source_id)
        if row["state"] in {"active", "recovery"}:
            raise ValueError("Stop or reconcile the recording before pausing")
        self._commit(source_id, dict(row, state="paused"))

    def resume(self, owner, source_id):
        row = self._owned(owner, source_id)
        if row["state"] != "paused" or row["authorized_until"] <= self.clock():
            raise ValueError("Source must be paused and authorization still valid")
        self._commit(source_id, dict(row, state="waiting"))

    def remove(self, owner, source_id):
        row = self._owned(owner, source_id)
        if row["state"] in {"active", "recovery"}:
            raise ValueError("Stop or reconcile the recording before removal")
        self._commit(source_id, None)

    def source_online(self, source_id, session_id):
        """Accept one authenticated source start event, once per session.

        The caller must reserve a shared recorder slot before invoking this
        method. A True return only commits intent; it does not start FFmpeg.
        """
        row = self.rows.get(source_id)
        if row is None or not isinstance(session_id, str) or not _SOURCE_ID.fullmatch(session_id):
            return False
        now = self.clock()
        if row["authorized_until"] <= now:
            if row["state"] not in {"active", "recovery", "expired"}:
                self._commit(source_id, dict(row, state="expired"))
            return False
        if row["state"] != "waiting" or row["session_id"] == session_id:
            return False
        self._commit(source_id, dict(row, state="active", session_id=session_id, started_at=now))
        return True

    def stop_due(self, source_id):
        """True only for an active session whose authorization or cap ended."""
        row = self.rows.get(source_id)
        if not row or row["state"] != "active":
            return False
        now = self.clock()
        return (now >= row["authorized_until"]
                or now >= row["started_at"] + MAX_SESSION_SECONDS)

    def session_finished(self, source_id, session_id, *, verified_settled):
        """Call after recorder stop and durable delivery/recovery handoff.

        A stale or mismatched event cannot complete a different recording.
        Unverified outcomes require explicit recovery, not silent restart.
        """
        row = self.rows.get(source_id)
        if row is None or row["state"] not in {"active", "recovery"} or row["session_id"] != session_id:
            return False
        if verified_settled is not True:
            state = "recovery"
        elif row["authorized_until"] <= self.clock():
            state = "expired"
        else:
            state = "waiting"
        self._commit(source_id, dict(row, state=state, started_at=None))
        return True
