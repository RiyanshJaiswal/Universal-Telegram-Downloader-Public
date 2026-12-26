from __future__ import annotations

import json
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from proxy_domain_store import ProxyDomainStore


class ProxyDomainStoreTests(unittest.TestCase):
    def test_add_remove_and_restart_preserve_domain_allowlist(self):
        with tempfile.TemporaryDirectory() as temp:
            path = Path(temp) / "proxy-domains.json"
            store = ProxyDomainStore(path, ("existing.example",))
            self.assertEqual(store.change("add", "https://WWW.Example.COM/video"), ("existing.example", "www.example.com"))
            self.assertEqual(store.change("add", "www.example.com"), ("existing.example", "www.example.com"))
            self.assertEqual(json.loads(path.read_text()), ["existing.example", "www.example.com"])
            self.assertEqual(ProxyDomainStore(path, ("ignored.example",)).domains, store.domains)
            self.assertEqual(store.change("remove", "existing.example"), ("www.example.com",))
            self.assertEqual(ProxyDomainStore(path).domains, ("www.example.com",))

    def test_invalid_input_leaves_existing_allowlist_unchanged(self):
        with tempfile.TemporaryDirectory() as temp:
            path = Path(temp) / "proxy-domains.json"
            store = ProxyDomainStore(path)
            store.change("add", "example.com")
            original = path.read_bytes()
            for action, domain in (
                ("add", "example.com,evil.com"),
                ("add", "not a domain"),
                ("add", "localhost"),
                ("remove", "example.com\nother.example"),
                ("clear", "example.com"),
            ):
                with self.subTest(action=action, domain=domain):
                    with self.assertRaises((ValueError, RuntimeError)):
                        store.change(action, domain)
                    self.assertEqual(store.domains, ("example.com",))
                    self.assertEqual(path.read_bytes(), original)

    def test_replace_failure_preserves_previous_file_and_state(self):
        with tempfile.TemporaryDirectory() as temp:
            path = Path(temp) / "proxy-domains.json"
            store = ProxyDomainStore(path)
            store.change("add", "example.com")
            with patch("proxy_domain_store.os.replace", side_effect=OSError("disk failure")):
                with self.assertRaises(OSError):
                    store.change("add", "other.example")
            self.assertEqual(store.domains, ("example.com",))
            self.assertEqual(ProxyDomainStore(path).domains, ("example.com",))
            self.assertEqual(list(path.parent.glob(".proxy-domains-*")), [])

    def test_malformed_persisted_data_rejected(self):
        with tempfile.TemporaryDirectory() as temp:
            path = Path(temp) / "proxy-domains.json"
            path.write_text('{"domains": ["example.com"]}')
            with self.assertRaises(ValueError):
                ProxyDomainStore(path)
