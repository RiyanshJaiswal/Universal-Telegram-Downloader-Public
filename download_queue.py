"""In-memory FIFO admission queue, separate from the existing download engine."""
import asyncio
import uuid
from dataclasses import dataclass
from collections import deque


@dataclass
class Entry:
    key: str
    owner: int
    label: str
    ready: asyncio.Future
    task: asyncio.Task | None = None


class DownloadQueue:
    def __init__(self, limit, max_waiting=50):
        self.limit = limit
        self.max_waiting = max_waiting
        self.waiting = deque()
        self.active = {}

    def submit(self, owner, label, operation, on_done):
        if len(self.waiting) >= self.max_waiting:
            raise ValueError("Download queue is full. Try again after a task finishes.")
        entry = Entry(uuid.uuid4().hex[:12], owner, label, asyncio.get_running_loop().create_future())

        async def run():
            await entry.ready
            await operation()

        entry.task = asyncio.create_task(run(), name=f"queued-download-{entry.key}")
        self.waiting.append(entry)

        def finished(task):
            self.active.pop(entry.key, None)
            if entry in self.waiting:
                self.waiting.remove(entry)
            try:
                on_done(task)
            finally:
                self.dispatch()

        entry.task.add_done_callback(finished)
        self.dispatch()
        return entry

    def dispatch(self):
        while self.waiting and len(self.active) < self.limit:
            entry = self.waiting.popleft()
            if entry.task.done() or entry.task.cancelling():
                continue
            self.active[entry.key] = entry
            if not entry.ready.done():
                entry.ready.set_result(None)

    def position(self, entry):
        return next((i for i, item in enumerate(self.waiting, 1) if item is entry), None)

    def change(self, owner, key, action):
        entry = next((item for item in self.waiting if item.key == key and item.owner == owner), None)
        if entry is None or entry.task.done() or entry.task.cancelling():
            return False
        if action == "priority":
            self.waiting.remove(entry)
            self.waiting.appendleft(entry)
        elif action == "cancel":
            self.waiting.remove(entry)
            entry.task.cancel()
        else:
            return False
        self.dispatch()
        return True
