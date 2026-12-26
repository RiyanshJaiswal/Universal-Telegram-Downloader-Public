from __future__ import annotations

import asyncio
import unittest
from unittest.mock import AsyncMock, patch

from url_security import UnsafeURL, validate_public_http_url


class FakeLoop:
    def __init__(self, addresses: list[str]):
        self.addresses = addresses

    async def getaddrinfo(self, hostname, port, **kwargs):
        return [
            (2, 1, 6, "", (address, port))
            for address in self.addresses
        ]


class URLSecurityTests(unittest.IsolatedAsyncioTestCase):
    async def test_rejects_loopback_literal(self):
        with self.assertRaises(UnsafeURL):
            await validate_public_http_url("http://127.0.0.1:8080/admin")

    async def test_rejects_private_dns_answer(self):
        with patch("url_security.asyncio.get_running_loop", return_value=FakeLoop(["10.0.0.7"])):
            with self.assertRaises(UnsafeURL):
                await validate_public_http_url("https://example.test.invalid/file")

    async def test_rejects_mixed_public_and_private_dns_answers(self):
        with patch("url_security.asyncio.get_running_loop", return_value=FakeLoop(["8.8.8.8", "192.168.1.2"])):
            with self.assertRaises(UnsafeURL):
                await validate_public_http_url("https://media.example/file")

    async def test_accepts_public_dns_answer(self):
        with patch("url_security.asyncio.get_running_loop", return_value=FakeLoop(["8.8.8.8"])):
            await validate_public_http_url("https://media.example/file")

    async def test_rejects_non_http_scheme(self):
        with self.assertRaises(UnsafeURL):
            await validate_public_http_url("file:///etc/passwd")

    async def test_rejects_embedded_credentials(self):
        with self.assertRaises(UnsafeURL):
            await validate_public_http_url("https://user:pass@example.com/file")

    async def test_dns_failure_is_blocked(self):
        fake_loop = FakeLoop([])
        fake_loop.getaddrinfo = AsyncMock(side_effect=OSError("DNS unavailable"))
        with patch("url_security.asyncio.get_running_loop", return_value=fake_loop):
            with self.assertRaises(UnsafeURL):
                await validate_public_http_url("https://does-not-resolve.invalid/file")


if __name__ == "__main__":
    unittest.main()
