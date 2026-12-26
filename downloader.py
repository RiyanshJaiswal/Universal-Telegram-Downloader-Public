from __future__ import annotations

import asyncio
import glob
import json
import math
import os
import re
import shutil
import signal
import subprocess
import sys
import tempfile
import uuid
from dataclasses import dataclass, field
from pathlib import Path
from typing import Callable, Optional
from urllib.parse import quote, urlparse, urlunparse

import httpx
import yt_dlp

from download_proxy import (
    proxy_url_for_target,
    redact_proxy_credentials,
    subprocess_env_without_proxy_pool,
)
from stream_availability import StreamCheckError
from process_utils import communicate_with_timeout, terminate_process_tree

URL_RE = re.compile(r"https?://\S+", re.IGNORECASE)
HLS_RE = re.compile(r"(?:\.m3u8(?:\?|$)|\.m3u8\b)", re.IGNORECASE)
DASH_RE = re.compile(r"(?:\.mpd(?:\?|$)|\.mpd\b)", re.IGNORECASE)
LIVE_HOST_RE = re.compile(r"(?:chaturbate\.com|stripchat\.com|superchatlive\.com)", re.IGNORECASE)
MEDIA_EXTENSIONS = {".mp4", ".mkv", ".ts", ".webm", ".m4v", ".mov"}
DOWNLOAD_EXTENSIONS = MEDIA_EXTENSIONS | {".jpg", ".jpeg", ".png", ".webp", ".gif"}
QUALITY_HEIGHTS = {"480p": 480, "720p": 720, "1080p": 1080}
MIN_LIVE_RECORDING_SECONDS = 10.0



OFFICIAL = {
    "xhamster": "xhamster.com",
    "xvideos": "www.xvideos.com",
    "pornhub": "www.pornhub.com",
    "xnxx": "xnxx.com",
    "youporn": "youporn.com",
    "redtube": "redtube.com",
    "spankbang": "spankbang.com",
    "tube8": "tube8.com",
    "tnaflix": "tnaflix.com",
}

# Retain the separate, existing exact-host integrations outside the nine-brand
# normalizer. These are deliberately not eligible for substring matching.
EXACT_VIDEO_HOSTS = {
    host: "www." + domain
    for domain in ("eporner.com", "faphouse.com")
    for host in (domain, "www." + domain)
}


def to_official(url: str) -> str:
    """Canonicalize configured brand hostnames; return unmatched input verbatim."""
    original = url
    candidate = url.strip()
    if not re.match(r"^https?://", candidate, re.IGNORECASE):
        candidate = "https://" + candidate
    try:
        parsed = urlparse(candidate)
        hostname = parsed.hostname
    except ValueError:
        return original
    if not hostname:
        return original

    # Ignore only the final label. Keep digits (e.g. tube8).
    labels = [label.replace("-", "").replace("_", "")
              for label in hostname.lower().split(".")[:-1]]
    for brand, canonical in OFFICIAL.items():
        if any(brand in label for label in labels):
            return urlunparse(("https", canonical, parsed.path, parsed.params,
                               parsed.query, ""))
    return original


def _normalize_download_url(url: str) -> str:
    """Canonicalize URLs, retaining pinned extractor host compatibility."""
    normalized = to_official(url)
    # The public normalizer deliberately returns xnxx.com as configured.
    # The pinned XNXX extractor requires the www host, so adapt only at
    # the download boundary, including already-canonical input.
    try:
        parsed = urlparse(normalized)
        if parsed.hostname == "xnxx.com" and parsed.scheme == "https":
            return urlunparse(("https", "www.xnxx.com", parsed.path,
                               parsed.params, parsed.query, ""))
    except ValueError:
        return url
    if normalized != url:
        return normalized
    candidate = url.strip()
    if not re.match(r"^https?://", candidate, re.IGNORECASE):
        candidate = "https://" + candidate
    try:
        parsed = urlparse(candidate)
        if parsed.username is not None or parsed.password is not None:
            return url
        canonical = EXACT_VIDEO_HOSTS.get(parsed.hostname or "")
    except ValueError:
        return url
    if canonical:
        return urlunparse(("https", canonical, parsed.path, parsed.params,
                           parsed.query, ""))
    return url


@dataclass
class DownloadResult:
    path: Path
    title: str
    engine: str
    source_url: str
    additional_paths: list[Path] = field(default_factory=list)


@dataclass
class LiveJob:
    job_id: str
    process: Optional[asyncio.subprocess.Process]
    output_dir: Path
    source_url: str
    title: str
    log_path: Path
    quality: str
    stop_requested: bool = False
    ended_early: bool = False
    recorded_seconds: float = 0.0


def parse_ytdlp_worker_result(stdout: bytes) -> dict:
    """Parse the worker JSON result, tolerating stray log lines on stdout."""
    output = stdout.decode("utf-8", errors="replace").strip()
    candidates = [output]
    candidates.extend(line.strip() for line in reversed(output.splitlines()) if line.strip())

    for candidate in candidates:
        try:
            data = json.loads(candidate)
        except (ValueError, TypeError):
            continue
        if isinstance(data, dict) and isinstance(data.get("path"), str) and data["path"].strip():
            return data

    preview = output[:300].replace(chr(10), " ")
    raise RuntimeError(
        "yt-dlp worker returned an invalid result"
        + (f" (stdout: {preview})" if preview else " (stdout was empty)")
    )


def classify_download_network_error(error: Exception | str) -> str | None:
    """Classify connection failures without exposing raw URLs or credentials."""
    detail = str(error).lower()
    # Never retry a known access denial, restriction, rate limit or certificate error.
    if any(marker in detail for marker in (
        "http error 401", "http error 403", "http error 429", "http error 451",
        "access denied", "forbidden", "geo-blocked", "not available in your country",
        "age-restricted", "age restricted", "age verification", "login required",
        "authentication required", "certificate verify failed", "certificate verification",
        "captcha", "too many requests", "private video", "restricted by source",
    )):
        return "restricted"
    if any(marker in detail for marker in (
        "connection reset by peer", "connection reset", "recv failure",
        "proxyerror", "proxy error", "unable to connect to proxy",
        "proxy connect", "tunnel connection failed",
        "remote end closed connection", "temporary failure in name resolution",
        "temporarily unavailable", "connection timed out", "read timed out",
    )):
        return "transient"
    if "sslerror" in detail or "curl: (35)" in detail or "tls handshake" in detail:
        return "tls"
    return None


def summarize_worker_failure(stderr: bytes) -> str:
    """Keep a bounded error summary and preserve earlier access-denial signals."""
    detail = stderr.decode("utf-8", errors="replace")
    # Never expose raw subprocess output, which can contain signed URLs.
    kind = classify_download_network_error(detail)
    if kind == "restricted":
        return "Access denied or restricted by source"
    if kind == "tls":
        return "TLS handshake failed"
    if kind == "transient":
        if "unable to download webpage" in detail.lower():
            return "Unable to download webpage: connection interrupted or reset"
        return "Source connection reset or interrupted"
    lowered = detail.lower()
    if "the downloaded file is empty" in lowered:
        return "Downloaded media file is empty"
    if "failed to parse json" in lowered or "jsondecodeerror" in lowered:
        return "Source returned invalid JSON"
    if "no media file was produced" in lowered:
        return "No media file was produced"
    if "file exceeds the configured size limit" in lowered:
        return "File exceeds the configured size limit"
    return "Extractor failed to produce media"


class Downloader:
    def __init__(
        self,
        timeout_seconds: int,
        user_agent: str = "",
        max_file_size_mb: int = 50,
        download_dir: str = "",
        cookies_file: str = "",
        threads_cookies_file: str = "",
        progress_file: str = "",
        proxy_urls: tuple[str, ...] = (),
        proxy_domains: tuple[str, ...] = (),
    ) -> None:
        self.timeout_seconds = timeout_seconds
        self.user_agent = user_agent or (
            "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
            "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/142.0.0.0 Safari/537.36"
        )
        self.max_file_size_bytes = max(1, max_file_size_mb) * 1024 * 1024
        self.download_dir = Path(download_dir or tempfile.gettempdir()).expanduser()
        self.download_dir.mkdir(parents=True, exist_ok=True)
        self.cookies_file = str(Path(cookies_file).expanduser()) if cookies_file else ""
        self.threads_cookies_file = (
            str(Path(threads_cookies_file).expanduser()) if threads_cookies_file else ""
        )
        self.progress_file = Path(progress_file) if progress_file else None
        # Per-domain download proxy pool; empty domains disables proxying.
        self.proxy_urls = tuple(proxy_urls)
        self.proxy_domains = tuple(proxy_domains)
        self._stripchat_user_id_cache: dict[str, str] = {}

    def _check_file_size(self, path: Path) -> None:
        if path.is_file() and path.stat().st_size > self.max_file_size_bytes:
            raise RuntimeError(
                f"Downloaded file exceeds the configured {self.max_file_size_bytes // (1024 * 1024)} MB limit"
            )

    def _progress_hook(self, data: dict) -> None:
        if data.get("status") == "downloading" and (data.get("downloaded_bytes") or 0) > self.max_file_size_bytes:
            raise yt_dlp.utils.DownloadError("Download aborted: file exceeds the configured size limit")
        if self.progress_file and data.get("status") == "downloading":
            progress = {
                "status": "downloading",
                "downloaded_bytes": int(data.get("downloaded_bytes") or 0),
                "total_bytes": int(data.get("total_bytes") or data.get("total_bytes_estimate") or 0),
                "speed": float(data.get("speed") or 0),
                "eta": int(data.get("eta") or 0) if data.get("eta") is not None else None,
            }
            try:
                temp_path = self.progress_file.with_suffix(self.progress_file.suffix + ".tmp")
                temp_path.write_text(json.dumps(progress), encoding="utf-8")
                os.replace(temp_path, self.progress_file)
            except OSError:
                pass
        if data.get("status") == "finished" and data.get("filename"):
            self._check_file_size(Path(data["filename"]))

    def _proxy_for(self, url: str, exclude: str = "") -> str:
        return proxy_url_for_target(
            url, self.proxy_urls, self.proxy_domains, exclude=exclude
        )

    def _yt_dlp_options(
        self, output_dir: Path, url: str = "", proxy_url: str = ""
    ) -> dict:
        # Prefer a combined 480p stream for Pornhub and Eporner, with the
        # existing best combined format fallback. Other sites stay unchanged.
        hostname = (urlparse(url).hostname or "").lower()
        is_threads = hostname == "threads.com" or hostname.endswith(".threads.com") or hostname == "threads.net" or hostname.endswith(".threads.net")
        format_selector = "bv*+ba/b"
        if (hostname == "pornhub.com" or hostname.endswith(".pornhub.com")
                or hostname in {"eporner.com", "www.eporner.com"}):
            format_selector = "best[height<=480]/best"

        options = {
            "outtmpl": str(output_dir / "%(title).180B [%(id)s].%(ext)s"),
            "format": format_selector,
            "merge_output_format": "mp4",
            "noplaylist": not is_threads,
            "quiet": True,
            "no_warnings": True,
            "retries": 3,
            "fragment_retries": 3,
            "concurrent_fragment_downloads": 4,
            "socket_timeout": 30,
            "progress_hooks": [self._progress_hook],
            "max_filesize": self.max_file_size_bytes,
            "http_headers": {"User-Agent": self.user_agent},
        }
        is_x = hostname == "x.com" or hostname.endswith(".x.com") or hostname == "twitter.com" or hostname.endswith(".twitter.com")
        if proxy_url:
            options["proxy"] = proxy_url
        cookie_file = self.cookies_file if is_x else (self.threads_cookies_file if is_threads else "")
        if cookie_file:
            cookie_path = Path(cookie_file)
            if not cookie_path.is_file():
                site = "X" if is_x else "Threads"
                raise RuntimeError(f"The configured {site} cookies file does not exist or is not a file.")
            options["cookiefile"] = str(cookie_path)
        return options

    def _find_media(self, output_dir: Path) -> Optional[Path]:
        candidates = []
        for ext in DOWNLOAD_EXTENSIONS | {".m3u8"}:
            candidates.extend(output_dir.glob(f"*{ext}"))
        return max(candidates, key=lambda p: p.stat().st_mtime) if candidates else None

    def _find_live_media(self, output_dir: Path) -> Optional[Path]:
        candidates = [
            p for p in output_dir.glob("*")
            if p.is_file() and p.stat().st_size > 0 and p.suffix.lower() in MEDIA_EXTENSIONS
        ]
        return max(candidates, key=lambda p: p.stat().st_size) if candidates else None


    async def _probe_media_duration(self, path: Path) -> Optional[float]:
        """Return media duration in seconds when ffprobe is available."""
        ffprobe = shutil.which("ffprobe")
        if not ffprobe:
            return None
        proc = await asyncio.create_subprocess_exec(
            ffprobe,
            "-v", "error",
            "-show_entries", "format=duration",
            "-of", "default=noprint_wrappers=1:nokey=1",
            str(path),
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
            start_new_session=(os.name != "nt"),
        )
        try:
            stdout, _ = await communicate_with_timeout(proc, 15, "Live recording duration probe")
        except TimeoutError:
            return None
        if proc.returncode != 0:
            return None
        try:
            duration = float(stdout.decode("ascii", errors="replace").strip())
        except (TypeError, ValueError):
            return None
        return duration if duration >= 0 else None

    async def validate_recorded_video(self, path: Path) -> float:
        """Fail closed for salvaged media: finite duration and a real video stream."""
        duration = await self._probe_media_duration(path)
        if duration is None or not math.isfinite(duration) or duration < MIN_LIVE_RECORDING_SECONDS:
            raise RuntimeError("Retained recording has no verified playable duration of at least 10 seconds.")
        ffprobe = shutil.which("ffprobe")
        if not ffprobe:
            raise RuntimeError("FFprobe is required to validate retained recordings.")
        proc = await asyncio.create_subprocess_exec(
            ffprobe, "-v", "error", "-select_streams", "v:0",
            "-show_entries", "stream=codec_type", "-of", "default=nw=1:nk=1",
            str(path), stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE,
            start_new_session=(os.name != "nt"),
        )
        stdout, _ = await communicate_with_timeout(proc, 15, "Retained recording validation")
        if proc.returncode != 0 or b"video" not in stdout.lower().splitlines():
            raise RuntimeError("Retained recording has no verified video stream.")
        return duration

    @staticmethod
    def _canonical_live_url(url: str) -> str:
        parsed = urlparse(url)
        host = (parsed.hostname or "").lower()
        if host not in {"superchatlive.com", "www.superchatlive.com"}:
            return url
        if parsed.username is not None or parsed.password is not None or parsed.port is not None:
            return url
        return urlunparse(("https", "stripchat.com", parsed.path, parsed.params, parsed.query, ""))

    @staticmethod
    def is_live_url(url: str) -> bool:
        hostname = (urlparse(url).hostname or "").lower()
        return hostname in {"superchatlive.com", "www.superchatlive.com"} or any(
            hostname == platform or hostname.endswith("." + platform)
            for platform in ("chaturbate.com", "stripchat.com")
        )

    @staticmethod
    def _slug_from_url(url: str, host: str) -> Optional[str]:
        parsed = urlparse(url)
        hostname = (parsed.hostname or "").lower()
        if parsed.username is not None or parsed.password is not None:
            return None
        if hostname != host and not hostname.endswith("." + host):
            return None
        parts = [p for p in parsed.path.split("/") if p]
        return parts[0] if parts else None

    @staticmethod
    def _ffmpeg_headers(headers: dict[str, str]) -> str:
        return "".join(f"{k}: {v}\r\n" for k, v in headers.items())

    async def _ffprobe_hls(self, url: str, headers: dict[str, str], proxy_url: str = "") -> bool:
        if not shutil.which("ffprobe"):
            return False
        blob = self._ffmpeg_headers(headers)
        args = [
            "ffprobe", "-v", "error", "-rw_timeout", "8000000",
            *(["-http_proxy", proxy_url] if proxy_url else []),
            "-user_agent", self.user_agent, "-headers", blob,
            "-show_entries", "stream=codec_type,width,height",
            "-of", "json", url,
        ]
        try:
            proc = await asyncio.create_subprocess_exec(
                *args,
                stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.PIPE,
                start_new_session=(os.name != "nt"),
                env=subprocess_env_without_proxy_pool(),
            )
            stdout, _ = await communicate_with_timeout(proc, 15, "HLS probe")
            if proc.returncode != 0:
                return False
            data = json.loads(stdout.decode("utf-8", errors="replace") or "{}")
            return any(s.get("codec_type") == "video" for s in (data.get("streams") or []))
        except (TimeoutError, OSError, json.JSONDecodeError):
            return False

    async def _resolve_chaturbate(self, url: str, proxy_url: str = "") -> tuple[str, dict[str, str], str]:
        username = self._slug_from_url(url, "chaturbate.com")
        if not username:
            raise RuntimeError("Invalid Chaturbate URL")
        csrf = uuid.uuid4().hex.upper()
        headers = {
            "User-Agent": self.user_agent,
            "Referer": f"https://chaturbate.com/{username}/",
            "Origin": "https://chaturbate.com",
            "X-Requested-With": "XMLHttpRequest",
            "X-CSRFToken": csrf,
            "Content-Type": "application/x-www-form-urlencoded; charset=UTF-8",
        }
        async with httpx.AsyncClient(
            headers=headers, cookies={"csrftoken": csrf}, timeout=20,
            follow_redirects=True, proxy=proxy_url or None, trust_env=False,
        ) as client:
            response = await client.post(
                "https://chaturbate.com/get_edge_hls_url_ajax/",
                data={"room_slug": username, "bandwidth": "high"},
            )
            response.raise_for_status()
            data = response.json()
        if data.get("success") is not True or data.get("room_status") != "public" or not data.get("url"):
            raise RuntimeError("Chaturbate public HLS stream unavailable")
        return str(data["url"]), {
            "User-Agent": self.user_agent,
            "Referer": f"https://chaturbate.com/{username}/",
            "Origin": "https://chaturbate.com",
        }, username

    async def _resolve_stripchat(self, url: str, proxy_url: str = "") -> tuple[str, dict[str, str], str]:
        username = self._slug_from_url(url, "stripchat.com")
        if not username:
            raise StreamCheckError("Invalid Stripchat URL")

        page_url = f"https://stripchat.com/{username}"
        headers = {
            "User-Agent": self.user_agent,
            "Referer": page_url,
            "Origin": "https://stripchat.com",
            "X-Requested-With": "XMLHttpRequest",
            "Accept": "application/json, text/plain, */*",
        }
        cache_key = username.casefold()

        async with httpx.AsyncClient(
            headers=headers, timeout=20, follow_redirects=True,
            proxy=proxy_url or None, trust_env=False,
        ) as client:
            async def resolve_model_id() -> str:
                cached_id = self._stripchat_user_id_cache.get(cache_key)
                if cached_id:
                    return cached_id

                id_endpoint = (
                    "https://stripchat.com/api/front/users/user-ids/"
                    f"{quote(username, safe='')}"
                )
                id_response = await client.get(id_endpoint)
                try:
                    id_response.raise_for_status()
                except httpx.HTTPStatusError as exc:
                    raise StreamCheckError(
                        f"Stripchat model-ID lookup failed with HTTP {id_response.status_code}"
                    ) from exc

                try:
                    id_payload = id_response.json()
                except ValueError as exc:
                    raise StreamCheckError("Stripchat model-ID lookup returned invalid JSON") from exc
                raw_model_id = id_payload.get("id") if isinstance(id_payload, dict) else None
                model_id = str(raw_model_id or "").strip()
                if not model_id or not model_id.isdigit():
                    raise StreamCheckError("Stripchat did not return a valid model ID for this username")

                self._stripchat_user_id_cache[cache_key] = model_id
                return model_id

            refreshed_id = False
            retried_metadata = False
            while True:
                model_id = await resolve_model_id()
                endpoint = f"https://stripchat.com/api/front/v2/models/{quote(model_id, safe='')}/cam"
                response = await client.get(endpoint)
                if response.status_code == 404 and not refreshed_id:
                    # A cached username->ID mapping can become stale after a
                    # profile rename. Resolve the ID once more, then retry.
                    refreshed_id = True
                    self._stripchat_user_id_cache.pop(cache_key, None)
                    continue
                try:
                    response.raise_for_status()
                except httpx.HTTPStatusError as exc:
                    raise StreamCheckError(
                        f"Stripchat camera lookup failed with HTTP {response.status_code}"
                    ) from exc
                try:
                    data = response.json()
                except ValueError as exc:
                    raise StreamCheckError("Stripchat camera lookup returned invalid JSON") from exc
                if not isinstance(data, dict):
                    raise StreamCheckError("Stripchat camera lookup returned no model data")

                user = (data.get("user") or {}).get("user") or {}
                cam = data.get("cam") or {}
                status = str(user.get("status") or "unknown").lower()
                if status != "public":
                    reason = "creator offline" if status in {"off", "offline"} else "public session unconfirmed"
                    raise StreamCheckError(reason)

                stream_name = str(cam.get("streamName") or "").strip()
                if stream_name or retried_metadata:
                    break
                # Public status can appear before stream metadata. Check the
                # same endpoint once more, and reverify public status.
                retried_metadata = True
                await asyncio.sleep(2)

            view_servers = cam.get("viewServers") or {}
            server = str(view_servers.get("flashphoner-hls") or "").strip()
            # Since December 2026, public camera responses can omit streamName.
            # The static playlist uses the model ID in that case. A successful
            # playlist and video probe below remain mandatory before recording.
            sid = quote(stream_name or model_id, safe="")
            candidates: list[str] = [
                f"https://edge-hls.sacdnssedge.com/hls/{sid}/master/{sid}_auto.m3u8",
            ]
            if server:
                candidates.extend([
                    f"https://b-{server}.doppiocdn.com/hls/{sid}/master_{sid}.m3u8",
                    f"https://b-{server}.doppiocdn.com/hls/{sid}/{sid}.m3u8",
                ])
            candidates.extend([
                f"https://edge-hls.doppiocdn.com/hls/{sid}/master/{sid}_auto.m3u8",
                f"https://edge-hls.doppiocdn.com/hls/{sid}/master/{sid}.m3u8",
            ])

            probe_headers = {
                "User-Agent": self.user_agent,
                "Referer": page_url,
                "Origin": "https://stripchat.com",
            }
            errors: list[str] = []
            for stream_url in dict.fromkeys(candidates):
                try:
                    probe = await client.get(stream_url, headers=probe_headers)
                    if probe.status_code != 200 or "#EXTM3U" not in probe.text[:8192]:
                        errors.append(f"HTTP {probe.status_code}" if probe.status_code != 200 else "invalid playlist")
                        continue
                    if await self._ffprobe_hls(stream_url, probe_headers, proxy_url):
                        return stream_url, probe_headers, username
                    errors.append("no verified video")
                except httpx.HTTPError as exc:
                    errors.append(type(exc).__name__)

        summary = ", ".join(dict.fromkeys(errors))
        raise StreamCheckError(f"public session reported, playlist check failed ({summary})")

    async def _resolve_public_stream(
        self, url: str, proxy_url: str | None = None
    ) -> tuple[str, dict[str, str], str, str]:
        url = self._canonical_live_url(url)
        if proxy_url is None:
            proxy_url = self._proxy_for(url)
        host = (urlparse(url).hostname or "").lower()
        if host == "chaturbate.com" or host.endswith(".chaturbate.com"):
            stream, headers, title = await self._resolve_chaturbate(url, proxy_url)
            return stream, headers, title, "chaturbate-api"
        if host == "stripchat.com" or host.endswith(".stripchat.com"):
            stream, headers, title = await self._resolve_stripchat(url, proxy_url)
            return stream, headers, title, "stripchat-hls"
        raise RuntimeError("Unsupported live platform")

    def download_with_ytdlp(
        self, url: str, output_dir: Path, proxy_url: str = ""
    ) -> DownloadResult:
        options = self._yt_dlp_options(output_dir, url=url, proxy_url=proxy_url)
        temp_cookie_path: Optional[Path] = None

        try:
            source_cookie_file = options.get("cookiefile")
            if source_cookie_file:
                # yt-dlp saves cookie updates when YoutubeDL closes. Never let it
                # write back to the read-only, mounted source cookie file.
                fd, temp_cookie_name = tempfile.mkstemp(
                    prefix=".yt-dlp-cookies-",
                    suffix=".txt",
                    dir=output_dir,
                )
                os.close(fd)
                temp_cookie_path = Path(temp_cookie_name)
                shutil.copyfile(source_cookie_file, temp_cookie_path)
                os.chmod(temp_cookie_path, 0o600)
                options["cookiefile"] = str(temp_cookie_path)

            with yt_dlp.YoutubeDL(options) as ydl:
                info = ydl.extract_info(url, download=True)
                path = self._find_media(output_dir)
                if not path:
                    raise RuntimeError("yt-dlp finished but no media file was produced")
                self._check_file_size(path)
                return DownloadResult(path, str(info.get("title") or path.stem), "yt-dlp", url)
        finally:
            if temp_cookie_path is not None:
                temp_cookie_path.unlink(missing_ok=True)

    async def start_live_recording(
        self, url: str, quality: str = "original", proxy_url: str | None = None
    ) -> LiveJob:
        if proxy_url is None:
            proxy_url = self._proxy_for(self._canonical_live_url(url))
        if quality not in (*QUALITY_HEIGHTS.keys(), "original"):
            raise ValueError("Invalid quality")

        output_dir = Path(tempfile.mkdtemp(prefix="utd-live-", dir=self.download_dir))
        output_path = output_dir / "live.ts"
        log_path = output_dir / "live.log"
        log_handle = log_path.open("ab")
        process: Optional[asyncio.subprocess.Process] = None
        title = "Live stream"
        engine = "live-ffmpeg"

        try:
            stream_url, stream_headers, title, resolver_engine = await self._resolve_public_stream(url, proxy_url)
            engine = f"{resolver_engine}-ffmpeg"
            args = [
                "ffmpeg", "-hide_banner", "-loglevel", "warning",
                *(["-http_proxy", proxy_url] if proxy_url else []),
                "-user_agent", self.user_agent,
                "-headers", self._ffmpeg_headers(stream_headers),
                "-reconnect", "1", "-reconnect_streamed", "1", "-reconnect_delay_max", "10",
                "-i", stream_url,
                "-map", "0:v:0",
                "-map", "0:a?",
                "-c", "copy",
                "-f", "mpegts",
                "-fs", str(max(1, self.max_file_size_bytes - 2 * 1024 * 1024)),
                str(output_path),
            ]
            process = await asyncio.create_subprocess_exec(
                *args,
                stdout=log_handle,
                stderr=log_handle,
                start_new_session=(os.name != "nt"),
                env=subprocess_env_without_proxy_pool(),
            )
            return LiveJob(uuid.uuid4().hex[:12], process, output_dir, url, f"{title} ({engine})", log_path, quality)
        except BaseException:
            # Cancellation during live startup must also terminate the FFmpeg process.
            if process is not None and process.returncode is None:
                await terminate_process_tree(process)
            # A failed recorder start normally has no media. If FFmpeg did create
            # data before failing, retain it for diagnosis/recovery.
            partial_media = self._find_live_media(output_dir)
            if partial_media is None:
                shutil.rmtree(output_dir, ignore_errors=True)
            # Keep the exact resolver error. Do not fall back to Streamlink's URL
            # handler because Stripchat is not a built-in Streamlink plugin.
            raise
        finally:
            log_handle.close()

    async def monitor_live_recording(
        self,
        job: LiveJob,
        *,
        on_finalizing: Optional[Callable[[], None]] = None,
    ) -> DownloadResult:
        """Wait for recording to stop, then finalize it.

        The optional callback runs after the recorder exits and the TS file is
        validated, immediately before MP4 conversion starts.
        """
        if job.process is None:
            raise RuntimeError("Cannot monitor a recovered job without an FFmpeg process")

        recording_size_limit = max(1, self.max_file_size_bytes - 2 * 1024 * 1024)
        while job.process.returncode is None:
            await asyncio.sleep(1)
            media = self._find_live_media(job.output_dir)
            if media and media.stat().st_size >= recording_size_limit:
                await self.stop_live_recording(job)
                break

        await job.process.wait()
        media = self._find_live_media(job.output_dir)
        if not media or media.stat().st_size == 0:
            details = ""
            try:
                details = job.log_path.read_text(errors="replace")[-3000:].strip()
                for pool_entry in self.proxy_urls:
                    details = redact_proxy_credentials(details, pool_entry)
            except Exception:
                pass
            raise RuntimeError(
                f"No recorded stream data was produced. {details}"
                if details else "No recorded stream data was produced"
            )

        self._check_file_size(media)

        duration = await self._probe_media_duration(media)
        if duration is not None and duration < MIN_LIVE_RECORDING_SECONDS:
            raise RuntimeError(
                f"Live recording was only {duration:.1f} seconds; at least "
                f"{MIN_LIVE_RECORDING_SECONDS:.0f} seconds are required. "
                "The partial recording and FFmpeg log have been retained on the server."
            )

        # The source can end naturally or fail before the requested stop. Do
        # not discard a usable clip, but never label it as a full recording.
        size_limit_reached = media.stat().st_size >= recording_size_limit
        if not job.stop_requested and not size_limit_reached:
            job.ended_early = True
            await self.validate_recorded_video(media)

        if on_finalizing is not None:
            on_finalizing()
        # Do not remove the recording directory here on errors. The caller
        # records the failure in SQLite and recovery can retry finalization.
        result = await self.finalize_live_recording(media, job)
        if job.ended_early:
            job.recorded_seconds = await self.validate_recorded_video(result.path)
            result.title += " (stream ended early — partial recording)"
        return result

    async def finalize_live_recording(self, source: Path, job: LiveJob) -> DownloadResult:
        output = job.output_dir / f"recording-{job.job_id}.mp4"
        target_height = QUALITY_HEIGHTS.get(job.quality)
        copy_requested = job.quality == "original"

        def build_args(stream_copy: bool) -> list[str]:
            args = [
                "ffmpeg", "-y", "-i", str(source),
                "-map", "0:v:0", "-map", "0:a:0?",
            ]
            if target_height:
                # -2 guarantees an even width while preserving aspect ratio.
                # Avoid force_original_aspect_ratio here because older FFmpeg builds
                # can still produce an odd width after that calculation.
                args += ["-vf", f"scale=-2:{target_height}"]
            if stream_copy:
                # Source-size output only changes the container to MP4; it does
                # not spend CPU decoding and encoding the recorded streams.
                args += ["-c", "copy"]
            else:
                args += [
                    "-c:v", "libx264", "-preset", "ultrafast", "-crf", "23",
                    "-pix_fmt", "yuv420p",
                    "-c:a", "aac", "-b:a", "128k",
                ]
            args += [
                "-movflags", "+faststart",
                "-fs", str(max(1, self.max_file_size_bytes - 1024 * 1024)),
                str(output),
            ]
            return args

        # Remux source-quality recordings first. If the input codecs cannot be
        # muxed into MP4, fall back to the compatible H.264/AAC transcode path.
        attempts = (True, False) if copy_requested else (False,)
        error_text = ""
        for stream_copy in attempts:
            output.unlink(missing_ok=True)
            proc = await asyncio.create_subprocess_exec(
                *build_args(stream_copy),
                stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.PIPE,
                start_new_session=(os.name != "nt"),
            )
            try:
                _, stderr = await communicate_with_timeout(
                    proc, self.timeout_seconds, "Live MP4 finalization"
                )
            except TimeoutError:
                output.unlink(missing_ok=True)
                raise
            error_text = stderr.decode(errors="replace")
            if proc.returncode == 0 and output.is_file() and output.stat().st_size > 0:
                break
            if not stream_copy:
                raise RuntimeError(f"FFmpeg MP4 conversion failed: {error_text[-2200:]}")
            output.unlink(missing_ok=True)
        else:
            raise RuntimeError(f"FFmpeg MP4 conversion failed: {error_text[-2200:]}")

        self._check_file_size(output)
        if not job.ended_early:
            source.unlink(missing_ok=True)
        return DownloadResult(output, f"{job.title} — {job.quality}", "FFmpeg", job.source_url)

    async def stop_live_recording(self, job: LiveJob) -> None:
        if job.process is None:
            return
        # Persist the user's intent even when FFmpeg exited just before the
        # Stop callback was handled.
        job.stop_requested = True
        if job.process.returncode is not None:
            return
        try:
            if os.name == "nt":
                job.process.terminate()
            else:
                os.killpg(job.process.pid, signal.SIGINT)
            await asyncio.wait_for(job.process.wait(), timeout=20)
        except asyncio.TimeoutError:
            await terminate_process_tree(job.process, grace_seconds=1)

    async def download_with_streamlink(
        self, url: str, output_dir: Path, proxy_url: str = ""
    ) -> DownloadResult:
        streamlink = shutil.which("streamlink")
        if not streamlink:
            raise RuntimeError("Streamlink is not installed")
        target = output_dir / f"stream-{uuid.uuid4().hex}.ts"

        with tempfile.TemporaryFile() as error_log, target.open("wb") as output:
            command = [streamlink, "--stdout"]
            if proxy_url:
                command += ["--http-proxy", proxy_url, "--https-proxy", proxy_url]
            command += [url, "best"]
            proc = await asyncio.create_subprocess_exec(
                *command,
                stdout=asyncio.subprocess.PIPE,
                stderr=error_log,
                start_new_session=(os.name != "nt"),
                env=subprocess_env_without_proxy_pool(),
            )
            try:
                async with asyncio.timeout(self.timeout_seconds):
                    while True:
                        chunk = await proc.stdout.read(1024 * 1024) if proc.stdout else b""
                        if not chunk:
                            break
                        if output.tell() + len(chunk) > self.max_file_size_bytes:
                            raise RuntimeError("Download exceeds configured size limit")
                        output.write(chunk)
                    await proc.wait()
            except BaseException:
                await terminate_process_tree(proc)
                target.unlink(missing_ok=True)
                raise

            error_log.seek(0)
            stderr = redact_proxy_credentials(
                error_log.read().decode(errors="replace"), proxy_url
            )

        if proc.returncode != 0 or not target.exists() or target.stat().st_size == 0:
            raise RuntimeError(f"Streamlink failed: {stderr[-1000:]}")
        self._check_file_size(target)
        return DownloadResult(target, "stream", "streamlink", url)

    async def _run_ytdlp_worker(
        self, url: str, output_dir: Path, progress_file: Path | None = None,
        proxy_url: str = "",
    ) -> DownloadResult:
        worker = Path(__file__).with_name("yt_dlp_worker.py")
        payload = json.dumps({
            "url": url,
            "output_dir": str(output_dir),
            "timeout_seconds": self.timeout_seconds,
            "user_agent": self.user_agent,
            "max_file_size_mb": self.max_file_size_bytes // (1024 * 1024),
            "cookies_file": self.cookies_file,
            "threads_cookies_file": self.threads_cookies_file,
            "progress_file": str(progress_file) if progress_file else "",
            "proxy_url": proxy_url,
        })
        # Payload goes over stdin, not argv: it may contain the selected
        # proxy URL with credentials, which must not appear in /proc cmdline.
        proc = await asyncio.create_subprocess_exec(
            sys.executable, str(worker),
            stdin=asyncio.subprocess.PIPE,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
            start_new_session=(os.name != "nt"),
            env=subprocess_env_without_proxy_pool(),
        )
        try:
            stdout, stderr = await communicate_with_timeout(
                proc, self.timeout_seconds, "yt-dlp download",
                input_data=payload.encode("utf-8"),
            )
        except TimeoutError:
            raise
        if proc.returncode != 0:
            raise RuntimeError(f"yt-dlp failed: {summarize_worker_failure(stderr)}")
        data = parse_ytdlp_worker_result(stdout)
        path = Path(data["path"])
        try:
            resolved_path = path.resolve(strict=True)
            resolved_root = output_dir.resolve(strict=True)
            if not resolved_path.is_relative_to(resolved_root) or not resolved_path.is_file():
                raise RuntimeError("yt-dlp worker returned a media path outside its job directory")
        except (OSError, RuntimeError) as exc:
            raise RuntimeError("yt-dlp worker did not produce a valid media file") from exc
        if resolved_path.stat().st_size == 0:
            raise RuntimeError("yt-dlp failed: Downloaded media file is empty")
        self._check_file_size(resolved_path)
        path = resolved_path
        additional_paths = []
        source_host = (urlparse(url).hostname or "").lower().rstrip(".")
        is_threads = (
            source_host == "threads.com" or source_host.endswith(".threads.com")
            or source_host == "threads.net" or source_host.endswith(".threads.net")
        )
        if is_threads:
            root = output_dir.resolve(strict=True)
            for candidate in sorted(output_dir.iterdir(), key=lambda item: item.name):
                if candidate == path or candidate.suffix.lower() not in DOWNLOAD_EXTENSIONS:
                    continue
                try:
                    resolved_candidate = candidate.resolve(strict=True)
                    if not resolved_candidate.is_relative_to(root) or not resolved_candidate.is_file():
                        continue
                except OSError:
                    continue
                self._check_file_size(resolved_candidate)
                additional_paths.append(resolved_candidate)
        return DownloadResult(
            path,
            str(data.get("title") or path.stem),
            str(data.get("engine") or "yt-dlp"),
            url,
            additional_paths,
        )

    @staticmethod
    def normalize_video_site_url(url: str) -> str:
        """Backward-compatible wrapper for the shared URL normalizer."""
        return to_official(url)

    async def download(
        self, url: str, progress_file: Path | None = None,
        *, output_dir: Path | None = None, proxy_url: str | None = None,
    ) -> DownloadResult:
        url = _normalize_download_url(url)
        if proxy_url is None:
            proxy_url = self._proxy_for(url)
        owns_output_dir = output_dir is None
        if output_dir is None:
            output_dir = Path(tempfile.mkdtemp(prefix="utd-", dir=self.download_dir))
        else:
            output_dir = Path(output_dir)
            output_dir.mkdir(parents=True, exist_ok=True)
        try:
            try:
                # Retry a transient extraction failure once, within the
                # existing total time budget. When a proxy pool is in use,
                # the retry goes through a different pool entry (a dead or
                # blocked proxy is a common transient cause); no alternate
                # host, auth or TLS settings are tried.
                deadline = asyncio.get_running_loop().time() + self.timeout_seconds
                try:
                    return await self._run_ytdlp_worker(
                        url, output_dir, progress_file, proxy_url
                    )
                except RuntimeError as exc:
                    remaining = deadline - asyncio.get_running_loop().time()
                    if (classify_download_network_error(exc) != "transient"
                            or remaining <= 2):
                        raise
                    await asyncio.sleep(2)
                    remaining = deadline - asyncio.get_running_loop().time()
                    if remaining <= 0:
                        raise
                    retry_proxy = (
                        self._proxy_for(url, exclude=proxy_url)
                        if proxy_url else proxy_url
                    )
                    async with asyncio.timeout(remaining):
                        return await self._run_ytdlp_worker(
                            url, output_dir, progress_file, retry_proxy
                        )
            except TimeoutError:
                # A timed-out worker process group has been terminated. Do not
                # start a second engine while the first one may still be running.
                raise
            except Exception as first_error:
                if (classify_download_network_error(first_error) not in {"restricted", "tls"}
                        and (HLS_RE.search(url) or DASH_RE.search(url))):
                    try:
                        return await self.download_with_streamlink(url, output_dir, proxy_url)
                    except Exception as second_error:
                        raise RuntimeError(
                            f"Download failed. yt-dlp: {first_error}; Streamlink: {second_error}"
                        ) from second_error
                raise RuntimeError(f"Download failed: {first_error}") from first_error
        except BaseException:
            # A caller-owned workspace must survive cancellation long enough for
            # /stop to package complete files; the caller is responsible for cleanup.
            if owns_output_dir:
                shutil.rmtree(output_dir, ignore_errors=True)
            raise
