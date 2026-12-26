from __future__ import annotations

import asyncio
import html
import json
import os
import re
import zipfile
from pathlib import Path
from urllib.parse import quote, urljoin, urlparse, urlunparse, urlencode

import httpx

from url_security import UnsafeURL, validate_public_http_url


GOFILE_HOST_RE = re.compile(r"(?:^|\.)gofile\.io$", re.IGNORECASE)
BUNKR_HOST_RE = re.compile(r"(?:^|\.)bunkr\.[a-z]{2,}$", re.IGNORECASE)
BUNKR_FILE_RE = re.compile(r"/f/([A-Za-z0-9_-]+)")
BUNKR_ALBUM_RE = re.compile(r"/a/([A-Za-z0-9_-]+)")
SNAPCHAT_HOST_RE = re.compile(r"(?:^|\.)snapchat\.com$", re.IGNORECASE)
SNAPCHAT_CDN_RE = re.compile(r"(?:^|\.)sc-cdn\.net$", re.IGNORECASE)

_MEDIA_EXTS = {
    ".mp4", ".mkv", ".webm", ".mov", ".m4v", ".avi", ".ts", ".m2ts",
    ".jpg", ".jpeg", ".png", ".gif", ".webp", ".avif",
    ".zip", ".rar", ".7z", ".pdf", ".mp3", ".m4a", ".wav", ".flac",
}



def _safe_filename(name: str, fallback: str = "download") -> str:
    name = html.unescape(name or "").strip().replace("\\", "_").replace("/", "_")
    name = re.sub(r"[\x00-\x1f\x7f]", "_", name)
    name = re.sub(r"\s+", " ", name).strip(" .")
    return name[:240] or fallback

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


def _filename_from_url(url: str, fallback: str = "download") -> str:
    path = urlparse(url).path
    name = Path(path).name
    return _safe_filename(name, fallback)


BUNKR_MAX_REDIRECTS = 5


async def _download_file(
    client: httpx.AsyncClient,
    url: str,
    destination: Path,
    max_bytes: int,
    headers: dict[str, str],
) -> int:
    """Stream a Bunkr file with a public-URL check on every redirect hop."""
    destination.parent.mkdir(parents=True, exist_ok=True)
    partial_path = destination.with_name(f".{destination.name}.part")
    partial_path.unlink(missing_ok=True)
    downloaded = 0
    current_url = url
    current_url_is_validated = False

    try:
        for redirect_count in range(BUNKR_MAX_REDIRECTS + 1):
            if not current_url_is_validated:
                await validate_public_http_url(current_url)
            current_url_is_validated = False
            async with client.stream(
                "GET",
                current_url,
                headers=headers,
                follow_redirects=False,
            ) as response:
                if response.is_redirect:
                    location = response.headers.get("Location")
                    if not location:
                        raise RuntimeError("Bunkr returned a redirect without a Location header")
                    if redirect_count >= BUNKR_MAX_REDIRECTS:
                        raise RuntimeError("Bunkr returned too many media redirects")
                    next_url = urljoin(current_url, location)
                    # Validate the redirect destination before any policy check
                    # or follow-up request. This catches private IPs/hostnames.
                    await validate_public_http_url(next_url)
                    if (
                        urlparse(current_url).scheme.lower() == "https"
                        and urlparse(next_url).scheme.lower() != "https"
                    ):
                        raise RuntimeError("Bunkr media redirects must remain HTTPS")
                    current_url = next_url
                    current_url_is_validated = True
                    continue

                response.raise_for_status()
                content_length = response.headers.get("Content-Length")
                if content_length:
                    try:
                        expected_size = int(content_length)
                    except ValueError:
                        expected_size = 0
                    if expected_size > max_bytes:
                        raise RuntimeError(
                            f"Bunkr file exceeds configured {max_bytes // (1024 * 1024)} MB limit"
                        )

                with partial_path.open("wb") as output:
                    async for chunk in response.aiter_bytes():
                        if not chunk:
                            continue
                        downloaded += len(chunk)
                        if downloaded > max_bytes:
                            raise RuntimeError(
                                f"Bunkr file exceeds configured {max_bytes // (1024 * 1024)} MB limit"
                            )
                        output.write(chunk)
                break
        else:
            raise RuntimeError("Bunkr returned too many media redirects")

        if downloaded == 0:
            raise RuntimeError("Bunkr returned an empty file")
        os.replace(partial_path, destination)
        return downloaded
    except BaseException:
        partial_path.unlink(missing_ok=True)
        raise


async def _bunkr_get_with_validated_redirects(
    client: httpx.AsyncClient,
    url: str,
    *,
    headers: dict[str, str] | None = None,
    max_redirects: int = BUNKR_MAX_REDIRECTS,
) -> tuple[httpx.Response, str]:
    """GET a Bunkr page while validating the destination before every redirect hop."""
    current_url = url
    current_url_is_validated = False
    for redirect_count in range(max_redirects + 1):
        if not current_url_is_validated:
            await validate_public_http_url(current_url)
        current_url_is_validated = False
        response = await client.get(
            current_url,
            headers=headers,
            follow_redirects=False,
        )
        if response.is_redirect:
            location = response.headers.get("Location")
            if not location:
                raise RuntimeError("Bunkr page redirected without a Location header")
            if redirect_count >= max_redirects:
                raise RuntimeError("Bunkr page returned too many redirects")
            next_url = urljoin(current_url, location)
            await validate_public_http_url(next_url)
            if (
                urlparse(current_url).scheme.lower() == "https"
                and urlparse(next_url).scheme.lower() != "https"
            ):
                raise RuntimeError("Bunkr page redirects must remain HTTPS")
            current_url = next_url
            current_url_is_validated = True
            continue
        response.raise_for_status()
        return response, current_url
    raise RuntimeError("Bunkr page returned too many redirects")


async def download_gofile(
    url: str,
    output_dir: Path,
    max_bytes: int,
    user_agent: str,
    proxy_url: str = "",
) -> tuple[Path, str, str] | None:
    """Compatibility wrapper for the single authoritative Gofile resolver."""
    parsed = urlparse(url)
    if not GOFILE_HOST_RE.search(parsed.hostname or ""):
        return None
    from gofile_resolver import download_gofile_robust

    return await download_gofile_robust(url, output_dir, max_bytes, user_agent, proxy_url=proxy_url)


def _bunkr_page_sources(page_text: str) -> tuple[str | None, str | None]:
    cdn_match = re.search(r'jsCDN\s*=\s*"([^"]+)"', page_text)
    sign_match = re.search(r'signUrl\s*=\s*"([^"]+)"', page_text)
    cdn = cdn_match.group(1).replace("\\/", "/") if cdn_match else None
    sign = sign_match.group(1).replace("\\/", "/") if sign_match else None
    return cdn, sign


def _trusted_bunkr_signer(sign_url: str) -> bool:
    parsed = urlparse(sign_url)
    host = (parsed.hostname or "").lower().rstrip(".")
    allowed = [
        item.strip().lower().lstrip(".").rstrip(".")
        for item in os.getenv("BUNKR_SIGN_ALLOWED_HOSTS", "cdn.cr").split(",")
        if item.strip()
    ]
    if parsed.scheme != "https" or parsed.username is not None or parsed.password is not None:
        return False
    return any(host == domain or host.endswith("." + domain) for domain in allowed)


async def _bunkr_signed_url(client: httpx.AsyncClient, page_url: str) -> tuple[str, str | None]:
    page, final_page_url = await _bunkr_get_with_validated_redirects(client, page_url)
    cdn_url, sign_url = _bunkr_page_sources(page.text)
    if not cdn_url or not sign_url:
        raise RuntimeError("Bunkr media/signing markers were not found on the page")
    if urlparse(cdn_url).scheme != "https":
        raise RuntimeError("Bunkr media CDN must use HTTPS")
    if not _trusted_bunkr_signer(sign_url):
        raise RuntimeError("Bunkr signing endpoint was not trusted")
    await validate_public_http_url(sign_url)
    await validate_public_http_url(cdn_url)
    cdn_path = urlparse(cdn_url).path
    sign_response = await client.get(
        sign_url,
        params={"path": cdn_path},
        headers={"Referer": final_page_url},
        follow_redirects=False,
    )
    sign_response.raise_for_status()
    data = sign_response.json()
    token = data.get("token")
    expiry = data.get("ex")
    if not token or not expiry:
        raise RuntimeError("Bunkr signing endpoint returned no token")
    parsed = urlparse(cdn_url)
    signed = urlunparse(parsed._replace(query=urlencode({"token": str(token), "ex": str(expiry)})))
    return signed, _bunkr_filename(page.text, signed)


def _bunkr_filename(page_text: str, signed_url: str) -> str:
    for pattern in (
        r'<h1[^>]*>(.*?)</h1>',
        r'<meta[^>]+property=["\']og:title["\'][^>]+content=["\']([^"\']+)',
        r'<title[^>]*>(.*?)</title>',
    ):
        match = re.search(pattern, page_text, re.IGNORECASE | re.DOTALL)
        if match:
            value = re.sub(r"<[^>]+>", "", match.group(1))
            value = html.unescape(value).strip()
            if value:
                return _safe_filename(value)
    return _filename_from_url(signed_url, "bunkr-file")


async def _bunkr_album_pages(client: httpx.AsyncClient, album_url: str) -> list[str]:
    pages: list[str] = []
    base = album_url.split("?", 1)[0]
    seen_items: set[str] = set()
    for page_no in range(1, 101):
        page_url = base if page_no == 1 else f"{base}?page={page_no}"
        response, final_page_url = await _bunkr_get_with_validated_redirects(client, page_url)
        matches = set(re.findall(r"""href=["']([^"']*/f/[A-Za-z0-9_-]+[^"']*)["']""", response.text, re.IGNORECASE))
        absolute = {
            candidate for candidate in (urljoin(final_page_url, item) for item in matches)
            if BUNKR_HOST_RE.search(urlparse(candidate).hostname or "")
        }
        new_items = absolute - seen_items
        if not new_items:
            break
        seen_items.update(new_items)
        pages.extend(sorted(new_items))
        if not re.search(r"""class=["'][^"']*pagination[^"']*["']""", response.text, re.IGNORECASE) and page_no == 1:
            break
    return pages


async def download_bunkr(url: str, output_dir: Path, max_bytes: int, user_agent: str, proxy_url: str = "") -> tuple[Path, str, str] | None:
    parsed = urlparse(url)
    if not BUNKR_HOST_RE.search(parsed.hostname or ""):
        return None
    headers = {"User-Agent": user_agent, "Referer": "https://bunkr.si/"}
    async with httpx.AsyncClient(
        headers=headers, timeout=30, follow_redirects=False,
        proxy=proxy_url or None, trust_env=False,
    ) as client:
        if BUNKR_FILE_RE.search(parsed.path):
            file_urls = [url]
        elif BUNKR_ALBUM_RE.search(parsed.path):
            file_urls = await _bunkr_album_pages(client, url)
            if not file_urls:
                raise RuntimeError("No Bunkr files were found in this album")
        else:
            raise RuntimeError("Unsupported Bunkr URL. Expected /f/<id> or /a/<id>")

        resolved: list[tuple[str, str]] = []
        for file_page in file_urls:
            signed, filename = await _bunkr_signed_url(client, file_page)
            resolved.append((signed, filename or _filename_from_url(signed, "bunkr-file")))

        if len(resolved) == 1:
            destination = output_dir / _safe_filename(resolved[0][1])
            await _download_file(client, resolved[0][0], destination, max_bytes, headers)
            return destination, destination.name, "bunkr"

        album_match = BUNKR_ALBUM_RE.search(parsed.path)
        album_id = album_match.group(1) if album_match else "album"
        zip_path = output_dir / f"bunkr-{album_id}.zip"
        total = 0
        used_names: set[str] = set()
        with zipfile.ZipFile(zip_path, "w", compression=zipfile.ZIP_STORED, allowZip64=True) as archive:
            for index, (file_url, filename) in enumerate(resolved, 1):
                candidate = _unique_filename(filename, used_names, index)
                remaining = max_bytes - total
                if remaining <= 0:
                    raise RuntimeError(f"Combined Bunkr download exceeds configured {max_bytes // (1024 * 1024)} MB limit")
                tmp = output_dir / f".bunkr-{index}-{candidate}"
                size = await _download_file(client, file_url, tmp, remaining, headers)
                total += size
                archive.write(tmp, arcname=candidate)
                tmp.unlink(missing_ok=True)
        if zip_path.stat().st_size > max_bytes:
            raise RuntimeError(f"Combined Bunkr ZIP exceeds configured {max_bytes // (1024 * 1024)} MB limit")
        return zip_path, zip_path.name, "bunkr"



def _snapchat_video_objects(value):
    if isinstance(value, dict):
        if isinstance(value.get("contentUrl"), str):
            yield value
        for child in value.values():
            yield from _snapchat_video_objects(child)
    elif isinstance(value, list):
        for child in value:
            yield from _snapchat_video_objects(child)


async def _snapchat_read_page(client, url, headers):
    current = url
    for _ in range(6):
        parsed = urlparse(current)
        host = (parsed.hostname or "").lower().rstrip(".")
        if parsed.scheme != "https" or not SNAPCHAT_HOST_RE.search(host):
            raise RuntimeError("Snapchat returned an unexpected redirect host")
        await validate_public_http_url(current)
        async with client.stream("GET", current, headers=headers, follow_redirects=False) as response:
            if response.is_redirect:
                location = response.headers.get("location")
                if not location:
                    raise RuntimeError("Snapchat returned an invalid redirect")
                current = urljoin(current, location)
                continue
            response.raise_for_status()
            body = bytearray()
            async for chunk in response.aiter_bytes():
                body.extend(chunk)
                if len(body) > 8 * 1024 * 1024:
                    raise RuntimeError("Snapchat page exceeded the size limit")
            return body.decode("utf-8", errors="replace"), str(response.url)
    raise RuntimeError("Snapchat returned too many redirects")


async def _snapchat_download_media(client, media_url, page_url, destination, max_bytes, user_agent):
    current = media_url
    partial = destination.with_name(f".{destination.name}.part")
    downloaded = 0
    try:
        for _ in range(6):
            parsed = urlparse(current)
            host = (parsed.hostname or "").lower().rstrip(".")
            if parsed.scheme != "https" or not SNAPCHAT_CDN_RE.search(host):
                raise RuntimeError("Snapchat returned an unexpected media host")
            await validate_public_http_url(current)
            headers = {"User-Agent": user_agent, "Referer": page_url}
            async with client.stream("GET", current, headers=headers, follow_redirects=False) as response:
                if response.is_redirect:
                    location = response.headers.get("location")
                    if not location:
                        raise RuntimeError("Snapchat returned an invalid media redirect")
                    current = urljoin(current, location)
                    continue
                response.raise_for_status()
                size = response.headers.get("Content-Length")
                if size and size.isdigit() and int(size) > max_bytes:
                    raise RuntimeError("Snapchat video exceeds the configured file-size limit")
                with partial.open("wb") as output:
                    async for chunk in response.aiter_bytes():
                        downloaded += len(chunk)
                        if downloaded > max_bytes:
                            raise RuntimeError("Snapchat video exceeds the configured file-size limit")
                        output.write(chunk)
                break
        else:
            raise RuntimeError("Snapchat returned too many media redirects")
        with partial.open("rb") as source:
            header = source.read(32)
        if downloaded >= 12 and b"ftyp" in header:
            suffix = ".mp4"
        elif downloaded >= 3 and header.startswith(b"\xff\xd8\xff"):
            suffix = ".jpg"
        elif downloaded >= 8 and header.startswith(b"\x89PNG\r\n\x1a\n"):
            suffix = ".png"
        elif downloaded >= 12 and header[:4] == b"RIFF" and header[8:12] == b"WEBP":
            suffix = ".webp"
        else:
            raise RuntimeError("Snapchat returned an unsupported or incomplete media file")
        final_path = destination.with_suffix(suffix)
        os.replace(partial, final_path)
        return final_path
    except Exception:
        partial.unlink(missing_ok=True)
        raise


async def download_snapchat(url, output_dir, max_bytes, user_agent, proxy_url=""):
    parsed = urlparse(url)
    if not SNAPCHAT_HOST_RE.search((parsed.hostname or "").lower()):
        return None
    video_id = Path(parsed.path).name
    headers = {"User-Agent": user_agent, "Accept": "text/html,application/xhtml+xml"}
    async with httpx.AsyncClient(
        timeout=30, follow_redirects=False,
        proxy=proxy_url or None, trust_env=False,
    ) as client:
        page, page_url = await _snapchat_read_page(client, url, headers)
        media_url, title = None, "Snapchat video"
        if "/spotlight/" in parsed.path.lower():
            for attrs, script in re.findall(r"<script\b([^>]*)>(.*?)</script\s*>", page, re.I | re.S):
                if not re.search(r"type\s*=\s*['\"]application/ld\+json['\"]", attrs):
                    continue
                try:
                    data = json.loads(html.unescape(script).strip())
                except (TypeError, ValueError):
                    continue
                for item in _snapchat_video_objects(data):
                    candidate_url = item.get("contentUrl", "")
                    host = (urlparse(candidate_url).hostname or "").lower()
                    if video_id in json.dumps(item, ensure_ascii=False) and SNAPCHAT_CDN_RE.search(host):
                        media_url = candidate_url
                        title = str(item.get("name") or item.get("headline") or title)
                        break
                if media_url:
                    break
        else:
            state = None
            for attrs, script in re.findall(r"<script\b([^>]*)>(.*?)</script\s*>", page, re.I | re.S):
                if "__NEXT_DATA__" in attrs:
                    try:
                        state = json.loads(html.unescape(script).strip())
                    except (TypeError, ValueError):
                        state = None
                    break
            if not state or str(state.get("query", {}).get("snapId", "")) != video_id:
                return None
            story = state.get("props", {}).get("pageProps", {}).get("story", {})
            snap = next((item for item in story.get("snapList", [])
                         if str(item.get("snapId", {}).get("value", "")) == video_id), None)
            if snap:
                media_url = snap.get("snapUrls", {}).get("mediaUrl")
                title = str(snap.get("snapTitle") or story.get("storyTitle") or title)
        host = (urlparse(media_url or "").hostname or "").lower()
        if not media_url or not SNAPCHAT_CDN_RE.search(host):
            return None
        title = _safe_filename(title)
        safe_id = re.sub(r"[^A-Za-z0-9_-]", "", video_id)[:100] or "video"
        destination = output_dir / f"{title[:160]} [{safe_id}]"
        final_path = await _snapchat_download_media(client, media_url, page_url, destination, max_bytes, user_agent)
        return final_path, title, "snapchat-jsonld"

async def download_special_host(
    url: str,
    output_dir: Path,
    max_bytes: int,
    user_agent: str,
    proxy_url: str = "",
) -> tuple[Path, str, str] | None:
    """Try explicit hosters without disturbing the normal yt-dlp path."""
    parsed = urlparse(url)
    host = (parsed.hostname or "").lower()
    if GOFILE_HOST_RE.search(host):
        return await download_gofile(url, output_dir, max_bytes, user_agent, proxy_url)
    if BUNKR_HOST_RE.search(host):
        return await download_bunkr(url, output_dir, max_bytes, user_agent, proxy_url)
    if SNAPCHAT_HOST_RE.search(host):
        return await download_snapchat(url, output_dir, max_bytes, user_agent, proxy_url)
    return None
