import asyncio
import tempfile
import unittest

from deploy_guard import DeployGuard, fcntl
from download_queue import DownloadQueue


class QueueTests(unittest.IsolatedAsyncioTestCase):
    async def test_priority_cancel_and_capacity(self):
        queue = DownloadQueue(2, max_waiting=3)
        started = []
        events = [asyncio.Event() for _ in range(5)]
        finished = []

        def add(owner, n):
            async def work():
                started.append(n)
                await events[n].wait()
            return queue.submit(owner, str(n), work, finished.append)

        entries = [add(1 if i != 3 else 2, i) for i in range(5)]
        try:
            await asyncio.sleep(0)
            self.assertEqual(started, [0, 1])
            self.assertEqual(queue.position(entries[2]), 1)
            with self.assertRaises(ValueError):
                add(1, 0)
            self.assertFalse(queue.change(1, entries[3].key, "cancel"))
            self.assertTrue(queue.change(1, entries[4].key, "priority"))
            self.assertEqual(queue.position(entries[4]), 1)
            self.assertTrue(queue.change(1, entries[2].key, "cancel"))
            events[0].set()
            await entries[0].task
            await asyncio.sleep(0)
            await asyncio.sleep(0)
            self.assertEqual(started, [0, 1, 4])
            self.assertLessEqual(len(queue.active), 2)
            self.assertFalse(queue.change(1, entries[4].key, "cancel"))
        finally:
            for entry in entries:
                entry.task.cancel()
            await asyncio.gather(*(entry.task for entry in entries), return_exceptions=True)
            await asyncio.sleep(0)
        self.assertEqual(len(finished), 5)
        self.assertFalse(queue.active)
        self.assertFalse(queue.waiting)

    async def test_cancel_before_runner_starts_releases_slot(self):
        queue = DownloadQueue(1)
        ran = []
        async def work():
            ran.append(True)
        first = queue.submit(1, "first", work, lambda task: None)
        second = queue.submit(1, "second", work, lambda task: None)
        first.task.cancel()
        await asyncio.gather(first.task, second.task, return_exceptions=True)
        self.assertEqual(ran, [True])
        self.assertFalse(queue.active)


@unittest.skipIf(fcntl is None, "Linux flock required")
class DeployGuardTests(unittest.TestCase):
    def test_shared_runtime_lease_blocks_exclusive_cutover_and_vice_versa(self):
        with tempfile.TemporaryDirectory() as directory:
            guard = DeployGuard(directory)
            guard.initialize()
            a = guard.acquire()
            b = guard.acquire()
            try:
                with guard.path.open("rb") as host:
                    with self.assertRaises(BlockingIOError):
                        fcntl.flock(host, fcntl.LOCK_EX | fcntl.LOCK_NB)
                    guard.release(a)
                    a = None
                    with self.assertRaises(BlockingIOError):
                        fcntl.flock(host, fcntl.LOCK_EX | fcntl.LOCK_NB)
                    guard.release(b)
                    b = None
                    fcntl.flock(host, fcntl.LOCK_EX | fcntl.LOCK_NB)
                    self.assertIsNone(guard.acquire())
                lease = guard.acquire()
                self.assertIsNotNone(lease)
                guard.release(lease)
            finally:
                guard.release(a)
                guard.release(b)
