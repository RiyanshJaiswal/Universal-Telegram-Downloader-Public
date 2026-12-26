from __future__ import annotations

import asyncio
import hashlib
import html
import json
import os
import re
import shutil
import tempfile
import time
import zipfile
from pathlib import Path
from urllib.parse import quote, urljoin, urlparse

import httpx

from process_utils import communicate_with_timeout
from url_security import validate_public_http_url

GOFILE_LANGUAGE = os.getenv("GOFILE_LANGUAGE", "en-US").strip() or "en-US"
GOFILE_LANGUAGE_FALLBACKS = tuple(dict.fromkeys([GOFILE_LANGUAGE, "en-US", "en"]))
GOFILE_DEFAULT_UA = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
    "(KHTML, like Gecko) Chrome/147.0.0.0 Safari/537.36 Edg/147.0.0.0"
)
# Set this only as an emergency override. The site-generated value is preferred
# because GoFile rotates the secret in its client-side WT script.
GOFILE_WT_SALT = os.getenv("GOFILE_WT_SALT", "5d4f7g8sd45fsd").strip() or "5d4f7g8sd45fsd"
GUEST_COOLDOWN = 90.0
ALTERNATE_CDN = os.getenv("GOFILE_ALTERNATE_CDN", "https://gofilecdn.eu.cc").rstrip("/")
_WT_TTL = 600.0

_guest_token: str | None = None
_guest_rate_limited_until = 0.0
_wt_salt: str | None = None
_wt_salt_at = 0.0
_guest_lock = asyncio.Lock()
_wt_lock = asyncio.Lock()


def _ua(user_agent: str) -> str:
    return user_agent.strip() or os.getenv("GOFILE_USER_AGENT", GOFILE_DEFAULT_UA)


def _content_id(url: str) -> str:
    match = re.search(r"/d/([^/?#]+)", urlparse(url).path)
    if not match:
        raise RuntimeError("Unsupported Gofile URL. Expected https://gofile.io/d/<id>")
    return match.group(1)


def _safe_filename(name: str, fallback: str = "gofile-file") -> str:
    value = html.unescape(name or "").strip().replace("/", "_").replace("\\", "_")
    value = re.sub(r"[\x00-\x1f\x7f]", "_", value)
    value = re.sub(r"\s+", " ", value).strip(" .")
    return value[:240] or fallback


def _unique_filename(name: str, used: set[str], index: int) -> str:
    safe = _safe_filename(name, f"file-{index}")
    stem, suffix = Path(safe).stem, Path(safe).suffix
    candidate = safe
    counter = 2
    while candidate.casefold() in used:
        candidate = f"{stem}-{counter}{suffix}"
        counter += 1
    used.add(candidate.casefold())
    return candidate


def _wt(user_agent: str, token: str, window: int, language: str, salt: str) -> str:
    raw = f"{user_agent}::{language}::{token}::{window}::{salt}"
    return hashlib.sha256(raw.encode()).hexdigest()


async def _discover_wt_salt(client: httpx.AsyncClient, user_agent: str, force: bool = False) -> str:
    global _wt_salt, _wt_salt_at
    async with _wt_lock:
        now = time.time()
        if not force and _wt_salt and now - _wt_salt_at < _WT_TTL:
            return _wt_salt

        request_headers = {
            "User-Agent": user_agent,
            "Accept": "text/html,application/xhtml+xml,application/javascript, text/javascript, */*;q=0.8",
            "Referer": "https://gofile.io/",
            "Origin": "https://gofile.io",
        }
        discovered_paths: list[str] = []
        try:
            await validate_public_http_url("https://gofile.io/")
            homepage = await client.get("https://gofile.io/", headers=request_headers)
            homepage.raise_for_status()
            match = re.search(
                r"""<script[^>]+src=["']([^"']*wt[^"'/]*\.js(?:\?[^"']*)?)["']""",
                homepage.text,
                re.IGNORECASE,
            )
            if match:
                candidate = urljoin("https://gofile.io/", html.unescape(match.group(1)))
                parsed_candidate = urlparse(candidate)
                host = (parsed_candidate.hostname or "").lower()
                if parsed_candidate.scheme == "https" and (host == "gofile.io" or host.endswith(".gofile.io")):
                    discovered_paths.append(candidate)
        except Exception:
            # Known paths below remain as a fallback when the home page changes.
            pass

        script_paths = tuple(dict.fromkeys([
            *discovered_paths,
            "https://gofile.io/js/wt.obf.js",
            "https://gofile.io/dist/js/wt.obf.js",
        ]))
        errors: list[str] = []
        for script_url in script_paths:
            try:
                await validate_public_http_url(script_url)
                response = await client.get(
                    script_url,
                    headers={**request_headers, "Accept": "application/javascript, text/javascript, */*;q=0.8"},
                )
                if response.status_code == 404:
                    continue
                response.raise_for_status()
                node = shutil_which_node()
                if not node:
                    raise RuntimeError("Node.js is required to evaluate GoFile's current WT script")
                helper = Path(__file__).with_name("gofile_wt.js")
                proc = await asyncio.create_subprocess_exec(
                    node,
                    str(helper),
                    stdin=asyncio.subprocess.PIPE,
                    stdout=asyncio.subprocess.PIPE,
                    stderr=asyncio.subprocess.PIPE,
                    env=_node_process_environment(),
                    start_new_session=(os.name != "nt"),
                )
                stdout, stderr = await communicate_with_timeout(
                    proc,
                    5,
                    "GoFile website-token generation",
                    response.text.encode("utf-8"),
                )
                if proc.returncode != 0:
                    raise RuntimeError(
                        stderr.decode(errors="replace").strip() or "WT helper failed"
                    )
                secret = stdout.decode("utf-8", errors="replace").strip()
                if not secret:
                    raise RuntimeError("GoFile WT helper returned an empty secret")
                _wt_salt = secret
                _wt_salt_at = now
                return secret
            except Exception as exc:
                errors.append(str(exc))

        # Explicit override remains available if GoFile changes its script and
        # the helper needs updating. This fallback matches the currently used
        # value in community clients; refresh it when GoFile rotates the salt.
        if GOFILE_WT_SALT:
            _wt_salt = GOFILE_WT_SALT
            _wt_salt_at = now
            return GOFILE_WT_SALT
        raise RuntimeError(
            "Could not obtain GoFile's current website-token secret. "
            + "; ".join(errors[-2:])
        )


def _node_process_environment() -> dict[str, str]:
    """Keep application credentials out of the GoFile website-script process."""
    child_env = {"PATH": os.environ.get("PATH", os.defpath)}
    # Windows may need SystemRoot to locate runtime DLLs. Do not pass the
    # application environment (BOT_TOKEN, OCI credentials, cookies, etc.).
    if os.name == "nt" and os.environ.get("SYSTEMROOT"):
        child_env["SYSTEMROOT"] = os.environ["SYSTEMROOT"]
    return child_env

def shutil_which_node() -> str | None:
    return shutil.which("node")


def _cache_path() -> Path:
    configured = os.getenv("GOFILE_CACHE_DIR", "").strip()
    root = Path(configured or os.getenv("DOWNLOAD_DIR", "") or tempfile.gettempdir()).expanduser()
    root.mkdir(parents=True, exist_ok=True)
    return root / ".gofile_guest_token.json"


def _load_cached_token() -> str | None:
    try:
        data = json.loads(_cache_path().read_text(encoding="utf-8"))
        token = str(data.get("token") or "").strip()
        return token or None
    except (OSError, ValueError, TypeError):
        return None


def _save_cached_token(token: str) -> None:
    path = _cache_path()
    payload = json.dumps({"token": token, "saved_at": int(time.time())})
    try:
        descriptor = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
        with os.fdopen(descriptor, "w", encoding="utf-8") as handle:
            handle.write(payload)
    except OSError:
        # The in-memory token remains usable when the host filesystem is read-only.
        pass


async def _create_guest(client: httpx.AsyncClient, user_agent: str, force: bool = False) -> str:
    global _guest_token, _guest_rate_limited_until
    async with _guest_lock:
        if not force and _guest_token:
            return _guest_token
        cached = None if force else _load_cached_token()
        if cached:
            _guest_token = cached
            return cached
        now = time.time()
        if now < _guest_rate_limited_until:
            raise RuntimeError(
                f"Gofile guest authorization is rate-limited; retry in {int(_guest_rate_limited_until - now)}s"
            )

        response = await client.post(
            "https://api.gofile.io/accounts",
            headers={
                "User-Agent": user_agent,
                "Accept": "application/json",
                "Referer": "https://gofile.io/",
                "Origin": "https://gofile.io",
            },
        )
        try:
            payload = response.json()
        except ValueError:
            payload = {}
        status = payload.get("status")
        if response.status_code < 400 and status == "ok":
            token = str((payload.get("data") or {}).get("token") or "").strip()
            if token:
                _guest_token = token
                _save_cached_token(token)
                return token
        if response.status_code == 429 or status == "error-rateLimit":
            retry_after = response.headers.get("Retry-After")
            try:
                cooldown = max(GUEST_COOLDOWN, min(900.0, float(retry_after))) if retry_after else GUEST_COOLDOWN
            except ValueError:
                cooldown = GUEST_COOLDOWN
            _guest_rate_limited_until = time.time() + cooldown
            raise RuntimeError(f"Gofile guest authorization is rate-limited; retry in {int(cooldown)}s")
        raise RuntimeError(f"Gofile guest authorization failed: HTTP {response.status_code}/{status or 'unknown'}")


async def _content_page(
    client: httpx.AsyncClient,
    user_agent: str,
    token: str,
    content_id: str,
    page: int = 1,
    language: str = "en-US",
) -> tuple[dict, str]:
    window = int(time.time() // 14400)
    salt = await _discover_wt_salt(client, user_agent)
    headers = {
        "User-Agent": user_agent,
        "Authorization": f"Bearer {token}",
        "Cookie": f"accountToken={token}",
        "X-Website-Token": _wt(user_agent, token, window, language, salt),
        "X-BL": language,
        "Referer": "https://gofile.io/",
        "Origin": "https://gofile.io",
        "Accept": "application/json",
    }
    params = {
        "contentFilter": "",
        "page": str(page),
        "pageSize": "1000",
        "sortField": "name",
        "sortDirection": "1",
    }
    response = await client.get(
        f"https://api.gofile.io/contents/{quote(content_id, safe='')}",
        params=params,
        headers=headers,
    )
    try:
        payload = response.json()
    except ValueError:
        payload = {}
    status = payload.get("status")
    if response.status_code == 429 or status == "error-rateLimit":
        retry_after = response.headers.get("Retry-After") or ""
        raise RuntimeError(
            f"Gofile content API is rate-limited{f'; Retry-After {retry_after}s' if retry_after else ''}"
        )
    if response.status_code == 401 or status in {
        "error-notPremium", "error-unauthorized", "error-notAuthenticated", "error-wrongToken"
    }:
        raise RuntimeError(f"Gofile authorization rejected (X-BL={language})")
    if response.status_code >= 400 or status != "ok":
        raise RuntimeError(f"Gofile content request failed: HTTP {response.status_code}/{status or 'unknown'}")
    return payload, language


async def _collect(
    client: httpx.AsyncClient,
    user_agent: str,
    token: str,
    content_id: str,
    results: list[tuple[str, str]],
    seen: set[str],
    language: str,
) -> None:
    if content_id in seen:
        return
    seen.add(content_id)
    payload, _ = await _content_page(client, user_agent, token, content_id, 1, language)
    data = payload.get("data") or {}
    if data.get("type") == "file" and data.get("link"):
        link = str(data["link"])
        results.append((link, _safe_filename(str(data.get("name") or Path(urlparse(link).path).name))))
        return
    for item in (data.get("children") or {}).values():
        if item.get("type") == "file" and item.get("link"):
            link = str(item["link"])
            results.append((link, _safe_filename(str(item.get("name") or Path(urlparse(link).path).name))))
        elif item.get("type") == "folder" and item.get("id") and item.get("canAccess") is not False:
            await _collect(client, user_agent, token, str(item["id"]), results, seen, language)


async def _download_file(
    client: httpx.AsyncClient,
    user_agent: str,
    file_url: str,
    destination: Path,
    max_bytes: int,
    token: str = "",
) -> int:
    current_url = file_url
    headers = {"User-Agent": user_agent, "Referer": "https://gofile.io/"}
    # A destination becomes visible to /stop recovery only after a full download.
    partial = destination.with_name(f".{destination.name}.part")
    partial.unlink(missing_ok=True)
    try:
        for _ in range(6):
            await validate_public_http_url(current_url)
            request_headers = dict(headers)
            current_host = (urlparse(current_url).hostname or "").lower()
            if token and (current_host == "gofile.io" or current_host.endswith(".gofile.io")):
                request_headers["Cookie"] = f"accountToken={token}"
            async with client.stream("GET", current_url, headers=request_headers, follow_redirects=False) as response:
                if response.status_code in {301, 302, 303, 307, 308}:
                    location = response.headers.get("location")
                    if not location:
                        raise RuntimeError("Gofile download returned a redirect without a Location header")
                    current_url = urljoin(current_url, location)
                    continue
                response.raise_for_status()
                content_length = response.headers.get("Content-Length")
                if content_length and int(content_length) > max_bytes:
                    raise RuntimeError(f"File exceeds configured {max_bytes // (1024 * 1024)} MB limit")
                written = 0
                with partial.open("wb") as handle:
                    async for chunk in response.aiter_bytes(1024 * 1024):
                        written += len(chunk)
                        if written > max_bytes:
                            raise RuntimeError(f"File exceeds configured {max_bytes // (1024 * 1024)} MB limit")
                        handle.write(chunk)
                os.replace(partial, destination)
                return written
        raise RuntimeError("Gofile download exceeded the redirect limit")
    except BaseException:
        partial.unlink(missing_ok=True)
        raise


async def _probe_alternate_cdn(client: httpx.AsyncClient, user_agent: str, content_id: str) -> str | None:
    """Probe the community-used alternate GoFile CDN, accepting binary responses only."""
    candidate = f"{ALTERNATE_CDN}/{quote(content_id, safe='')}"
    try:
        await validate_public_http_url(candidate)
        async with client.stream(
            "GET",
            candidate,
            headers={"User-Agent": user_agent, "Accept": "*/*", "Range": "bytes=0-0"},
            follow_redirects=False,
        ) as response:
            if response.status_code not in (200, 206):
                return None
            content_type = (response.headers.get("content-type") or "").lower()
            if any(value in content_type for value in (
                "text/html", "application/xhtml", "application/json", "text/plain"
            )):
                return None
            return candidate
    except Exception:
        return None


async def download_gofile_robust(
    url: str,
    output_dir: Path,
    max_bytes: int,
    user_agent: str = "",
    proxy_url: str = "",
) -> tuple[Path, str, str]:
    user_agent = _ua(user_agent)
    content_id = _content_id(url)
    timeout = httpx.Timeout(60.0, connect=20.0, read=60.0, write=60.0, pool=20.0)
    base_headers = {
        "User-Agent": user_agent,
        "Referer": "https://gofile.io/",
        "Origin": "https://gofile.io",
        "Accept": "application/json",
    }

    async with httpx.AsyncClient(
        headers=base_headers,
        timeout=timeout,
        follow_redirects=False,
        proxy=proxy_url or None,
        trust_env=False,
    ) as client:
        token = await _create_guest(client, user_agent)
        results: list[tuple[str, str]] = []
        last_auth_error: Exception | None = None

        async def collect_with_languages(current_token: str) -> bool:
            nonlocal last_auth_error
            for language in GOFILE_LANGUAGE_FALLBACKS:
                results.clear()
                try:
                    await _collect(client, user_agent, current_token, content_id, results, set(), language)
                    if results:
                        return True
                except RuntimeError as exc:
                    last_auth_error = exc
                    if "authorization rejected" not in str(exc).lower():
                        raise
                    await _discover_wt_salt(client, user_agent, force=True)
            return False

        try:
            found = await collect_with_languages(token)
            if not found:
                token = await _create_guest(client, user_agent, force=True)
                found = await collect_with_languages(token)

            if found:
                if len(results) == 1:
                    file_url, filename = results[0]
                    destination = output_dir / filename
                    await _download_file(client, user_agent, file_url, destination, max_bytes, token)
                    return destination, filename, "gofile"

                zip_path = output_dir / f"gofile-{content_id}.zip"
                total = 0
                used_names: set[str] = set()
                with zipfile.ZipFile(
                    zip_path, "w", compression=zipfile.ZIP_STORED, allowZip64=True
                ) as archive:
                    for index, (file_url, filename) in enumerate(results, 1):
                        archive_name = _unique_filename(filename, used_names, index)
                        remaining = max_bytes - total
                        if remaining <= 0:
                            raise RuntimeError(
                                f"Combined Gofile folder exceeds configured {max_bytes // (1024 * 1024)} MB limit"
                            )
                        temporary_file = output_dir / f".gofile-{index}-{archive_name}"
                        size = await _download_file(
                            client, user_agent, file_url, temporary_file, remaining, token
                        )
                        total += size
                        archive.write(temporary_file, arcname=archive_name)
                        temporary_file.unlink(missing_ok=True)
                if zip_path.stat().st_size > max_bytes:
                    raise RuntimeError(
                        f"Combined Gofile ZIP exceeds configured {max_bytes // (1024 * 1024)} MB limit"
                    )
                return zip_path, zip_path.name, "gofile-zip"
        except RuntimeError as exc:
            last_auth_error = exc
            if "exceeds configured" in str(exc).lower():
                raise

        # Keep the community-used alternate CDN as a last resort, but validate
        # the target and each download redirect before sending any bytes.
        alternate = await _probe_alternate_cdn(client, user_agent, content_id)
        if alternate:
            destination = output_dir / f"gofile_{content_id}"
            await _download_file(client, user_agent, alternate, destination, max_bytes)
            return destination, destination.name, "gofile-cdn"

        raise RuntimeError(str(last_auth_error or "Gofile authorization rejected"))
