from __future__ import annotations

import asyncio
import sys
import unittest

from process_utils import communicate_with_timeout


class ProcessUtilsTests(unittest.IsolatedAsyncioTestCase):
    async def test_communicate_returns_output_before_timeout(self):
        process = await asyncio.create_subprocess_exec(
            sys.executable,
            "-c",
            "print('worker-ok')",
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
            start_new_session=True,
        )
        stdout, _ = await communicate_with_timeout(process, 5, "test worker")
        self.assertEqual(process.returncode, 0)
        self.assertIn(b"worker-ok", stdout)

    async def test_communicate_passes_input_to_worker(self):
        process = await asyncio.create_subprocess_exec(
            sys.executable,
            "-c",
            "import sys; print(sys.stdin.read().upper())",
            stdin=asyncio.subprocess.PIPE,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
            start_new_session=True,
        )
        stdout, _ = await communicate_with_timeout(
            process, 5, "test input worker", b"hello"
        )
        self.assertEqual(process.returncode, 0)
        self.assertIn(b"HELLO", stdout)

    async def test_timeout_terminates_worker_process(self):
        process = await asyncio.create_subprocess_exec(
            sys.executable,
            "-c",
            "import time; time.sleep(30)",
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
            start_new_session=True,
        )
        with self.assertRaises(TimeoutError):
            await communicate_with_timeout(process, 0.05, "test worker")
        self.assertIsNotNone(process.returncode)


if __name__ == "__main__":
    unittest.main()
