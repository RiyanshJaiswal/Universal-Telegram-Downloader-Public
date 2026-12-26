from __future__ import annotations

import html
import os
import re
import json
import time
from pathlib import Path
from urllib.parse import urljoin, urlparse

import httpx

from url_security import validate_public_http_url


TURBO_HOST = "turbo.cr"
TURBO_CDN_SUFFIX = "turbocdn.st"
TURBO_VIDEO_RE = re.compile(r"^/(?:v|d)/([A-Za-z0-9_-]+)/?$", re.IGNORECASE)
MAX_REDIRECTS = 5


def is_turbo_url(url: str) -> bool:
    parsed = urlparse(url)
    host = (parsed.hostname or "").lower().rstrip(".")
    return host == TURBO_HOST and bool(TURBO_VIDEO_RE.fullmatch(parsed.path))


def _safe_filename(value: str, fallback: str) -> str:
    value = html.unescape(str(value or "")).strip().replace("/", "_").replace("\\", "_")
    value = re.sub(r"[\x00-\x1f\x7f]", "_", value)
    value = re.sub(r"\s+", " ", value).strip(" .")
    return value[:240] or fallback


def _trusted_cdn_url(url: str) -> bool:
    parsed = urlparse(url)
    host = (parsed.hostname or "").lower().rstrip(".")
    return (
        parsed.scheme.lower() == "https"
        and parsed.username is None
        and parsed.password is None
        and (host == TURBO_CDN_SUFFIX or host.endswith("." + TURBO_CDN_SUFFIX))
    )


async def _stream_signed_video(
    client: httpx.AsyncClient,
    url: str,
    destination: Path,
    max_bytes: int,
    headers: dict[str, str],
    progress_file: Path | None = None,
) -> int:
    current = url
    partial = destination.with_name(f".{destination.name}.part")
    partial.unlink(missing_ok=True)
    downloaded = 0
    started = time.monotonic()
    try:
        for redirect_no in range(MAX_REDIRECTS + 1):
            if not _trusted_cdn_url(current):
                raise RuntimeError("Turbo.cr returned an untrusted video CDN URL")
            await validate_public_http_url(current)
            async with client.stream("GET", current, headers=headers, follow_redirects=False) as response:
                if response.is_redirect:
                    location = response.headers.get("Location")
                    if not location:
                        raise RuntimeError("Turbo.cr CDN redirected without a Location header")
                    if redirect_no >= MAX_REDIRECTS:
                        raise RuntimeError("Turbo.cr CDN returned too many redirects")
                    next_url = urljoin(current, location)
                    if not _trusted_cdn_url(next_url):
                        raise RuntimeError("Turbo.cr CDN redirected to an untrusted host")
                    current = next_url
                    continue
                response.raise_for_status()
                content_length = response.headers.get("Content-Length")
                if content_length and content_length.isdigit() and int(content_length) > max_bytes:
                    raise RuntimeError(f"Turbo.cr video exceeds configured {max_bytes // (1024 * 1024)} MB limit")
                with partial.open("wb") as output:
                    async for chunk in response.aiter_bytes():
                        if not chunk:
                            continue
                        downloaded += len(chunk)
                        if downloaded > max_bytes:
                            raise RuntimeError(f"Turbo.cr video exceeds configured {max_bytes // (1024 * 1024)} MB limit")
                        output.write(chunk)
                        if progress_file:
                            elapsed = max(0.001, time.monotonic() - started)
                            speed = downloaded / elapsed
                            progress = {
                                "status": "downloading",
                                "downloaded_bytes": downloaded,
                                "total_bytes": int(content_length) if content_length and content_length.isdigit() else 0,
                                "speed": speed,
                                "eta": max(0, int((int(content_length) - downloaded) / speed)) if content_length and content_length.isdigit() and speed > 0 else None,
                            }
                            try:
                                temp_path = progress_file.with_suffix(progress_file.suffix + ".tmp")
                                temp_path.write_text(json.dumps(progress), encoding="utf-8")
                                os.replace(temp_path, progress_file)
                            except OSError:
                                pass
                break
        else:
            raise RuntimeError("Turbo.cr CDN returned too many redirects")
        if downloaded == 0:
            raise RuntimeError("Turbo.cr returned an empty video file")
        os.replace(partial, destination)
        return downloaded
    except BaseException:
        partial.unlink(missing_ok=True)
        raise


async def download_turbo(
    url: str,
    output_dir: Path,
    max_bytes: int,
    user_agent: str,
    progress_file: Path | None = None,
    proxy_url: str = "",
) -> tuple[Path, str, str]:
    """Resolve a Turbo.cr /v/<id> or /d/<id> URL and download its signed MP4."""
    parsed = urlparse(url)
    host = (parsed.hostname or "").lower().rstrip(".")
    match = TURBO_VIDEO_RE.fullmatch(parsed.path)
    if parsed.scheme.lower() != "https" or host != TURBO_HOST or not match:
        raise RuntimeError("Unsupported Turbo.cr URL. Expected https://turbo.cr/v/<video-id> or /d/<video-id>")

    video_id = match.group(1)
    embed_url = f"https://{TURBO_HOST}/embed/{video_id}"
    sign_url = f"https://{TURBO_HOST}/api/sign"
    await validate_public_http_url(sign_url)
    headers = {
        "User-Agent": user_agent,
        "Accept": "*/*",
        "Referer": embed_url,
    }
    timeout = httpx.Timeout(connect=15, read=30, write=15, pool=15)
    async with httpx.AsyncClient(
        timeout=timeout, follow_redirects=False,
        proxy=proxy_url or None, trust_env=False,
    ) as client:
        response = await client.get(sign_url, params={"v": video_id}, headers=headers)
        response.raise_for_status()
        try:
            data = response.json()
        except ValueError as exc:
            raise RuntimeError("Turbo.cr returned an invalid signing response") from exc
        if not isinstance(data, dict) or data.get("success") is not True:
            raise RuntimeError("Turbo.cr could not generate a download link for this video")
        signed_url = data.get("url")
        if not isinstance(signed_url, str) or not _trusted_cdn_url(signed_url):
            raise RuntimeError("Turbo.cr returned an invalid or untrusted video URL")
        filename = _safe_filename(
            data.get("original_filename") or data.get("filename"),
            f"{video_id}.mp4",
        )
        if not Path(filename).suffix:
            filename += ".mp4"
        output_dir.mkdir(parents=True, exist_ok=True)
        destination = output_dir / filename
        await _stream_signed_video(client, signed_url, destination, max_bytes, headers, progress_file)
    return destination, filename, "turbo.cr signed API"
