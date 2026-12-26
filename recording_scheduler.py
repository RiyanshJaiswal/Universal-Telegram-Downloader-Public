"""Bounded recording schedules for public streams the user is authorized to record."""
from __future__ import annotations

import asyncio
import json
import logging
import os
import time
import uuid
from datetime import datetime, timedelta
from pathlib import Path
from zoneinfo import ZoneInfo

from stream_availability import StreamCheckError

IST = ZoneInfo("Asia/Kolkata")
POLL_SECONDS = 60
# A Stripchat check can try five playlists (20s HTTP + 15s FFprobe each)
# after the DNS and camera lookups. Bound the whole check and respect expiry.
PROBE_TIMEOUT_SECONDS = 300
MAX_PENDING = 20
WATCH_SECONDS = 168 * 60 * 60
QUALITIES = {"480p", "720p", "1080p", "original"}
logger = logging.getLogger(__name__)


def parse_schedule(args, now=None):
    if len(args) != 5 or args[4].lower() != "confirm":
        raise ValueError("Usage: /schedule URL DELAY_MIN HH:MM|+DURATION_MIN QUALITY confirm (recording permission required)")
    url, delay, end, quality, _ = args
    now = now or datetime.now(IST)
    delay = int(delay)
    if not 0 <= delay <= 720 or quality not in QUALITIES:
        raise ValueError("Delay must be 0–720 minutes; quality: 480p, 720p, 1080p, original.")
    duration = None
    if end.startswith("+"):
        duration = int(end[1:]) * 60
        if not 60 <= duration <= 12 * 3600:
            raise ValueError("Duration must be 1–720 minutes.")
        expires = now.timestamp() + WATCH_SECONDS
    else:
        if len(end) != 5 or end[2] != ":":
            raise ValueError("Stop time must be HH:MM (IST) or +minutes.")
        parsed = datetime.strptime(end, "%H:%M")
        stop = now.replace(hour=parsed.hour, minute=parsed.minute, second=0, microsecond=0)
        if stop <= now:
            stop += timedelta(days=1)
        expires = stop.timestamp()
        if expires <= now.timestamp() + delay * 60:
            raise ValueError("Stop time must leave enough time for the start delay.")
    return dict(url=url, delay=delay * 60, expires=expires, duration=duration, quality=quality,
                resume_public=duration is not None, recorded_seconds=0.0)


class RecordingScheduler:
    def __init__(self, path, probe, start, stop, notify, capacity, allowed, *, settle=None, label=None, deploy_guard=None):
        self.path = Path(path)
        self.probe = probe
        self.start = start
        self.stop = stop
        self.notify = notify
        self.capacity = capacity
        self.allowed = allowed
        self.settle = settle
        self.label = label or (lambda url: "Scheduled stream")
        self.rows = {}
        self.tasks = {}
        self.jobs = {}
        self.online_since = {}
        self.last_check = {}
        self.started_at = {}
        self.finalizing = set()
        self.wake = {}
        self.closed = False
        self.deploy_guard = deploy_guard

    def save(self):
        self.path.parent.mkdir(parents=True, exist_ok=True)
        tmp = self.path.with_suffix(".tmp")
        fd = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
        with os.fdopen(fd, "w", encoding="utf-8") as f:
            json.dump(self.rows, f)
            f.flush()
            os.fsync(f.fileno())
        os.replace(tmp, self.path)

    def restore(self):
        if self.path.exists():
            self.rows = json.loads(self.path.read_text(encoding="utf-8"))
        for key, row in list(self.rows.items()):
            if not self.allowed(row["owner"]):
                self.rows.pop(key)
            elif row["state"] == "recording":
                # Existing live-job recovery owns any interrupted recording.
                self.rows.pop(key)
            elif row["expires"] <= time.time():
                self.rows.pop(key)
        self.save()
        for key in self.rows:
            self.launch(key)

    def add(self, owner, chat, spec):
        if self.closed:
            raise ValueError("Scheduler is shutting down.")
        if len(self.rows) >= MAX_PENDING:
            raise ValueError("Maximum number of schedules reached.")
        key = uuid.uuid4().hex[:10]
        self.rows[key] = dict(spec, owner=owner, chat=chat, state="waiting")
        try:
            self.save()
        except Exception:
            self.rows.pop(key, None)
            raise
        self.launch(key)
        return key

    def launch(self, key):
        self.wake[key] = asyncio.Event()
        self.tasks[key] = asyncio.create_task(self.run(key), name=f"record-schedule-{key}")

    def update(self, owner, key, field, value):
        row = self.rows.get(key)
        if not row or row["owner"] != owner:
            raise ValueError("Schedule not found.")
        if row["state"] == "recording":
            job = self.jobs.get(key)
            if field != "duration" or job is None or job.stop_requested or job.process is None or job.process.returncode is not None:
                raise ValueError("Only duration can be edited while actively recording.")
        if field == "delay":
            if type(value) is not int or not 0 <= value <= 720:
                raise ValueError("Delay must be 0–720 minutes.")
            value *= 60
        elif field == "duration":
            if type(value) is not int or not 1 <= value <= 720:
                raise ValueError("Duration must be 1–720 minutes.")
            if row["duration"] is None:
                raise ValueError("Fixed stop-time schedules cannot change duration.")
            value *= 60
            if row.get("recorded_seconds", 0) >= value:
                raise ValueError("Total duration must exceed the already saved recording time.")
        elif field == "quality":
            if value not in QUALITIES:
                raise ValueError("Invalid quality.")
        else:
            raise ValueError("Invalid setting.")
        old = row[field]
        row[field] = value
        try:
            self.save()
        except Exception:
            row[field] = old
            raise
        if key in self.wake:
            self.wake[key].set()

    def extend_expiry(self, owner, key):
        """Extend an unexpired duration-based schedule without resetting progress."""
        row = self.rows.get(key)
        if self.closed or not row or row["owner"] != owner or not self.allowed(owner):
            raise ValueError("Schedule not found.")
        if row["duration"] is None:
            raise ValueError("Fixed stop-time schedules cannot be extended.")
        if row["expires"] <= time.time():
            raise ValueError("Schedule has already expired.")
        old = row["expires"]
        row["expires"] = old + WATCH_SECONDS
        try:
            self.save()
        except Exception:
            row["expires"] = old
            raise
        if key in self.wake:
            self.wake[key].set()
        return row["expires"]

    def start_now(self, owner, key):
        row = self.rows.get(key)
        if not row or row["owner"] != owner or row["state"] != "waiting" or key not in self.online_since:
            raise ValueError("Schedule is not currently online and waiting.")
        self.update(owner, key, "delay", 0)

    async def wait_for_change(self, key, seconds):
        event = self.wake[key]
        if event.is_set():
            event.clear()
            return
        try:
            await asyncio.wait_for(event.wait(), timeout=seconds)
        except asyncio.TimeoutError:
            pass
        event.clear()

    async def tell(self, row, message):
        try:
            await asyncio.wait_for(self.notify(row, message), timeout=5)
        except Exception:
            logger.warning("Schedule notification failed", exc_info=True)

    def effective_delay(self, row):
        return 0 if row.get("resume_public") and row.get("recorded_seconds", 0) > 0 else row["delay"]

    async def _wait_for_deploy_lease(self):
        # Waiting schedules remain untouched while a cutover owns the lock.
        if self.deploy_guard is None:
            return None
        while not self.closed:
            lease = self.deploy_guard.acquire()
            if lease is not None:
                return lease
            await asyncio.sleep(1)
        return None

    async def run(self, key):
        row = self.rows[key]
        online_since = None
        creator = self.label(row["url"])
        resume = bool(row.get("resume_public") and row["duration"] is not None and self.settle)
        lease = None
        try:
            while not self.closed:
                if self.deploy_guard is not None and lease is None:
                    lease = await self._wait_for_deploy_lease()
                    if lease is None:
                        return
                if time.time() >= row["expires"]:
                    break
                if not self.allowed(row["owner"]):
                    return
                available = False
                try:
                    available = await asyncio.wait_for(
                        self.probe(row["url"]),
                        timeout=min(PROBE_TIMEOUT_SECONDS, max(0, row["expires"] - time.time())),
                    )
                    reason = "public stream verified" if available else "public stream unavailable"
                except StreamCheckError as exc:
                    reason = str(exc)
                except TimeoutError:
                    reason = "public stream check timed out"
                except Exception as exc:
                    # Third-party error messages may contain signed stream URLs.
                    reason = f"public stream check failed ({type(exc).__name__})"
                now = time.time()
                previous = self.last_check.get(key)
                if previous is None or previous[1] != reason:
                    logger.info("Recording schedule %s: %s", key, reason)
                self.last_check[key] = (now, reason)
                if available:
                    online_since = now if online_since is None else online_since
                    self.online_since[key] = online_since
                    if now - online_since >= self.effective_delay(row) and self.capacity() and now < row["expires"]:
                        # Persist intent before spawning; interrupted active jobs are owned by
                        # durable recording recovery, never restarted blindly after a crash.
                        row["state"] = "recording"
                        self.save()
                        try:
                            async with asyncio.timeout(max(0.1, row["expires"] - time.time())):
                                job = await self.start(row)
                        except asyncio.TimeoutError:
                            return
                        if job is None:
                            row["state"] = "waiting"
                            self.save()
                        else:
                            self.jobs[key] = job
                            self.started_at[key] = time.monotonic()
                            captured = float(row.get("recorded_seconds", 0))
                            remaining_target = row["duration"] - captured if row["duration"] is not None else None
                            end = time.time() + remaining_target if remaining_target is not None else row["expires"]
                            if resume:
                                end = min(end, row["expires"])
                            action = "recording resumed" if captured else "recording started"
                            await self.tell(row, f"{creator}: {action}. Estimated automatic stop if uninterrupted: {datetime.fromtimestamp(end, IST):%d %b %H:%M} IST.")
                            while job.process is not None and job.process.returncode is None and not job.stop_requested:
                                remaining = (self.started_at[key] + row["duration"] - captured - time.monotonic()
                                             if row["duration"] is not None else row["expires"] - time.time())
                                if resume:
                                    remaining = min(remaining, row["expires"] - time.time())
                                if remaining <= 0:
                                    break
                                await self.wait_for_change(key, min(2, remaining))
                            if job.process is not None and job.process.returncode is None and not job.stop_requested:
                                job.stop_requested = True
                                await self.stop(job)
                                await self.tell(row, f"{creator}: recording stopped; normal finalization/upload follows.")
                                return
                            # Explicit Stop, cancellation, size-limit stop and legacy schedules
                            # are terminal. Only verified early-ended media can earn resume credit.
                            if not resume or job.stop_requested or not self.allowed(row["owner"]):
                                return
                            self.finalizing.add(key)
                            self.online_since.pop(key, None)
                            self.started_at.pop(key, None)
                            try:
                                seconds = await self.settle(job)
                            finally:
                                self.finalizing.discard(key)
                            if job.stop_requested or not getattr(job, "ended_early", False) or not seconds or seconds <= 0:
                                await self.tell(row, f"{creator}: recording ended; no verified resume duration. Check Recover Recordings.")
                                return
                            row["recorded_seconds"] = captured + float(seconds)
                            self.jobs.pop(key, None)
                            remaining = row["duration"] - row["recorded_seconds"]
                            if remaining <= 0:
                                await self.tell(row, f"{creator}: requested recording duration reached.")
                                return
                            if time.time() >= row["expires"]:
                                break
                            row["state"] = "waiting"
                            online_since = None
                            self.save()
                            await self.tell(row, f"{creator}: public recording ended early. Saved {row['recorded_seconds'] / 60:.1f} min; {remaining / 60:.1f} min remaining. Waiting for permitted public availability.")
                else:
                    online_since = None
                    self.online_since.pop(key, None)
                # Only the verified idle/offline waiting interval may yield to
                # deployment. A probe, countdown, start, or finalization holds
                # the same shared lease continuously.
                if key not in self.online_since and lease is not None:
                    self.deploy_guard.release(lease)
                    lease = None
                await self.wait_for_change(key, min(POLL_SECONDS, max(0.01, row["expires"] - time.time())))
            captured = float(row.get("recorded_seconds", 0))
            await self.tell(row, f"{creator}: schedule expired. Previously saved {captured / 60:.1f} min." if captured
                            else f"{creator}: schedule expired without starting a recording.")
        except asyncio.CancelledError:
            raise
        except Exception:
            logger.exception("Recording schedule %s failed", key)
            await self.tell(row, f"{creator}: schedule failed. Check server logs.")
        finally:
            self.jobs.pop(key, None)
            self.online_since.pop(key, None)
            self.started_at.pop(key, None)
            self.finalizing.discard(key)
            self.last_check.pop(key, None)
            self.wake.pop(key, None)
            self.tasks.pop(key, None)
            try:
                if not self.closed:
                    # Cancellation from a Telegram handler already holds a
                    # shared lease; other cleanup must not mutate during cutover.
                    if self.deploy_guard is not None and lease is None:
                        lease = await self._wait_for_deploy_lease()
                    if not self.closed and (self.deploy_guard is None or lease is not None):
                        self.rows.pop(key, None)
                        self.save()
            finally:
                if lease is not None:
                    self.deploy_guard.release(lease)

    async def cancel(self, owner, key):
        row = self.rows.get(key)
        if not row or row["owner"] != owner:
            return False
        job = self.jobs.get(key)
        task = self.tasks.get(key)
        if task:
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)
        if job is not None and job.process is not None and job.process.returncode is None and not job.stop_requested:
            job.stop_requested = True
            await self.stop(job)
        self.rows.pop(key, None)
        self.save()
        return True

    async def cancel_owner(self, owner):
        keys = [key for key, row in self.rows.items() if row["owner"] == owner]
        for key in keys:
            await self.cancel(owner, key)
        return len(keys)

    async def shutdown(self):
        self.closed = True
        tasks = list(self.tasks.values())
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        self.save()
