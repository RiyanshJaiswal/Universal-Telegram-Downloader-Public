from __future__ import annotations

import os
import random
import re
from urllib.parse import urlparse

# Optional per-domain HTTP proxy pool for downloads.
#
# The proxy is used only when BOTH are configured:
#   DOWNLOAD_PROXY_URLS    comma- and/or newline-separated proxy URLs
#                          (http://user:pass@host:port), or the single
#                          DOWNLOAD_PROXY_URL for one proxy.
#   DOWNLOAD_PROXY_DOMAINS comma-separated hostnames; a download is proxied
#                          only when its URL host equals a listed domain or
#                          is a subdomain of one. Empty means no proxying,
#                          even when a pool is configured.
#
# Telegram API traffic is never proxied. One pool entry is chosen per
# download job and reused for every request/subprocess in that job so
# IP-bound signed URLs stay valid.

_PROXY_SCHEMES = {"http", "https"}
_DOMAIN_RE = re.compile(
    r"^(?=.{1,253}$)([a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?\.)*[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?$"
)


def _validate_proxy_url(entry: str, index: int) -> str:
    """Validate one pool entry. Errors name the entry index only, never the
    entry itself, because it may contain proxy credentials."""
    try:
        parsed = urlparse(entry)
        port = parsed.port
    except ValueError:
        raise RuntimeError(
            f"DOWNLOAD_PROXY_URLS entry {index} is not a valid proxy URL."
        ) from None
    if parsed.scheme.lower() not in _PROXY_SCHEMES:
        raise RuntimeError(
            f"DOWNLOAD_PROXY_URLS entry {index} must use the http or https "
            "scheme (SOCKS proxies are not supported)."
        )
    if not parsed.hostname:
        raise RuntimeError(
            f"DOWNLOAD_PROXY_URLS entry {index} is missing a proxy host."
        )
    if port is not None and not 1 <= port <= 65535:
        raise RuntimeError(
            f"DOWNLOAD_PROXY_URLS entry {index} has an invalid proxy port."
        )
    if parsed.path not in ("", "/") or parsed.query or parsed.fragment:
        raise RuntimeError(
            f"DOWNLOAD_PROXY_URLS entry {index} must not contain a path, "
            "query or fragment."
        )
    return entry


def parse_download_proxy_urls(pool_value: str, single_value: str = "") -> tuple[str, ...]:
    """Parse the proxy pool from DOWNLOAD_PROXY_URLS (comma/newline separated),
    falling back to the single DOWNLOAD_PROXY_URL. Empty means disabled."""
    raw = pool_value.strip() or single_value.strip()
    if not raw:
        return ()
    entries = [part.strip() for part in re.split(r"[,\n]", raw)]
    entries = [entry for entry in entries if entry]
    return tuple(
        _validate_proxy_url(entry, index)
        for index, entry in enumerate(entries, start=1)
    )


def parse_download_proxy_domains(value: str) -> tuple[str, ...]:
    """Parse DOWNLOAD_PROXY_DOMAINS into normalized hostnames."""
    domains: list[str] = []
    for part in re.split(r"[,\n]", value or ""):
        domain = part.strip().lower().rstrip(".")
        if not domain:
            continue
        # Tolerate a pasted URL or a leading wildcard; store the bare host.
        if "://" in domain:
            domain = (urlparse(domain).hostname or "").lower().rstrip(".")
        domain = domain.removeprefix("*.")
        if not _DOMAIN_RE.match(domain):
            raise RuntimeError(
                "DOWNLOAD_PROXY_DOMAINS must contain comma-separated "
                "hostnames such as example.com."
            )
        if domain not in domains:
            domains.append(domain)
    return tuple(domains)


def host_matches_proxy_domains(host: str | None, domains: tuple[str, ...]) -> bool:
    """Exact host or subdomain match. Lookalikes never match: a configured
    example.com matches example.com and www.example.com, but not
    evil-example.com or example.com.evil.com."""
    hostname = (host or "").strip().lower().rstrip(".")
    if not hostname or not domains:
        return False
    return any(
        hostname == domain or hostname.endswith("." + domain)
        for domain in domains
    )


def choose_proxy_url(
    proxy_urls: tuple[str, ...], *, exclude: str = ""
) -> str:
    """Pick one pool entry at random, optionally avoiding a failed entry."""
    if not proxy_urls:
        return ""
    candidates = [url for url in proxy_urls if url != exclude] or list(proxy_urls)
    return random.choice(candidates)


def proxy_url_for_target(
    url: str,
    proxy_urls: tuple[str, ...],
    proxy_domains: tuple[str, ...],
    *,
    exclude: str = "",
) -> str:
    """Return the proxy to use for one download job targeting ``url``, or ""
    for a direct connection. Proxying requires a pool AND a domain match."""
    if not proxy_urls or not proxy_domains:
        return ""
    try:
        host = urlparse(url).hostname
    except ValueError:
        return ""
    if not host_matches_proxy_domains(host, proxy_domains):
        return ""
    return choose_proxy_url(proxy_urls, exclude=exclude)


def redacted_proxy_url(proxy_url: str) -> str:
    """scheme://host:port form safe for logs; never includes credentials."""
    if not proxy_url:
        return ""
    try:
        parsed = urlparse(proxy_url)
        port = parsed.port
    except ValueError:
        return "<invalid proxy>"
    host = parsed.hostname or ""
    if ":" in host and not host.startswith("["):
        host = f"[{host}]"
    return f"{parsed.scheme.lower()}://{host}" + (f":{port}" if port else "")


def redact_proxy_credentials(text: str, proxy_url: str) -> str:
    """Remove a proxy URL (and its userinfo) from subprocess diagnostics."""
    if not text or not proxy_url:
        return text
    redacted = text.replace(proxy_url, redacted_proxy_url(proxy_url))
    try:
        parsed = urlparse(proxy_url)
    except ValueError:
        return redacted
    if parsed.username:
        userinfo = parsed.username
        if parsed.password:
            userinfo = f"{userinfo}:{parsed.password}"
        redacted = redacted.replace(f"{userinfo}@", "<redacted>@")
        if parsed.password:
            redacted = redacted.replace(parsed.password, "<redacted>")
    return redacted


def subprocess_env_without_proxy_pool() -> dict[str, str]:
    """Environment for download subprocesses without the proxy pool config.

    The selected proxy is passed explicitly (argv/options/stdin) where a
    tool needs it; the full pool with credentials should not sit in every
    child's /proc/<pid>/environ.
    """
    return {
        name: value
        for name, value in os.environ.items()
        if not name.startswith("DOWNLOAD_PROXY")
    }
