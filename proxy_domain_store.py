from __future__ import annotations

import json
import os
import tempfile
from pathlib import Path

from download_proxy import parse_download_proxy_domains


class ProxyDomainStore:
    """Persist the domain allowlist separately from proxy credentials."""

    def __init__(self, path: Path, initial: tuple[str, ...] = ()):
        self.path = path
        self.domains = tuple(initial)
        if path.exists():
            data = json.loads(path.read_text(encoding="utf-8"))
            if not isinstance(data, list) or not all(isinstance(item, str) for item in data):
                raise ValueError("Invalid proxy domain store")
            self.domains = parse_download_proxy_domains(",".join(data))

    def change(self, action: str, value: str) -> tuple[str, ...]:
        if action not in {"add", "remove"}:
            raise ValueError("Unknown action")
        if not value or "@" in value or any(c in value for c in ",\n\r\t "):
            raise ValueError("Enter one domain or URL at a time")
        parsed = parse_download_proxy_domains(value)
        if len(parsed) != 1 or "." not in parsed[0]:
            raise ValueError("Enter one valid website domain")
        domain = parsed[0]
        updated = list(self.domains)
        if action == "add" and domain not in updated:
            updated.append(domain)
        elif action == "remove" and domain in updated:
            updated.remove(domain)
        self.path.parent.mkdir(parents=True, exist_ok=True)
        fd, temp_path = tempfile.mkstemp(prefix=".proxy-domains-", dir=self.path.parent)
        try:
            with os.fdopen(fd, "w", encoding="utf-8") as file:
                json.dump(updated, file)
                file.flush()
                os.fsync(file.fileno())
            os.chmod(temp_path, 0o600)
            os.replace(temp_path, self.path)
        finally:
            if os.path.exists(temp_path):
                os.unlink(temp_path)
        self.domains = tuple(updated)
        return self.domains
