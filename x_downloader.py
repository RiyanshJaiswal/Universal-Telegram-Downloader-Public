from __future__ import annotations

import asyncio
import logging
import os
import re
import shutil
import tempfile
import time
import zipfile
from pathlib import Path
from urllib.parse import urlparse

from download_proxy import (
    redact_proxy_credentials,
    subprocess_env_without_proxy_pool,
)
from process_utils import terminate_process_tree

logger = logging.getLogger(__name__)

X_HOSTS = {"x.com", "www.x.com", "twitter.com", "www.twitter.com"}
X_USERNAME_RE = re.compile(r"^[A-Za-z0-9_]{1,15}$")
X_RESERVED_PATHS = {
    "home", "explore", "search", "notifications", "messages", "settings",
    "i", "intent", "share", "login", "logout", "account", "compose",
}
VIDEO_EXTENSIONS = {".mp4", ".m4v", ".mov", ".webm", ".mkv"}


def is_x_profile_url(url: str) -> bool:
    """Recognize a profile root or its Media tab, not individual posts."""
    try:
        parsed = urlparse(url)
        host = (parsed.hostname or "").lower()
        if parsed.scheme not in {"http", "https"} or host not in X_HOSTS:
            return False
        segments = [segment for segment in parsed.path.split("/") if segment]
        if (
            not segments
            or not X_USERNAME_RE.fullmatch(segments[0])
            or segments[0].lower() in X_RESERVED_PATHS
        ):
            return False
        return len(segments) == 1 or (len(segments) == 2 and segments[1].lower() == "media")
    except ValueError:
        return False


def normalize_x_profile_media_url(url: str) -> str:
    """Convert a supported profile root to the explicit X Media timeline URL."""
    if not is_x_profile_url(url):
        raise ValueError("A public X profile URL is required")
    parsed = urlparse(url)
    username = parsed.path.strip("/").split("/", 1)[0]
    return f"https://x.com/{username}/media"


async def _communicate_with_storage_guard(
    process: asyncio.subprocess.Process,
    media_dir: Path,
    timeout_seconds: int,
    minimum_free_bytes: int,
) -> tuple[bytes, bytes]:
    """Drain subprocess pipes while enforcing timeout and disk reserve."""
    communication = asyncio.create_task(process.communicate())
    started_at = time.monotonic()
    try:
        while not communication.done():
            if minimum_free_bytes:
                try:
                    free_space = shutil.disk_usage(media_dir).free
                except OSError as exc:
                    await terminate_process_tree(process)
                    await communication
                    raise RuntimeError("Cannot verify free storage during X profile download") from exc
                if free_space < minimum_free_bytes:
                    await terminate_process_tree(process)
                    await communication
                    raise RuntimeError(
                        "X profile download stopped to preserve the configured "
                        f"{minimum_free_bytes // (1024 * 1024)} MB free-space reserve."
                    )

            remaining = timeout_seconds - (time.monotonic() - started_at)
            if remaining <= 0:
                await terminate_process_tree(process)
                await communication
                raise TimeoutError(
                    f"X profile video download exceeded the {timeout_seconds:g}-second timeout."
                )
            try:
                await asyncio.wait_for(asyncio.shield(communication), timeout=min(1.0, remaining))
            except asyncio.TimeoutError:
                continue
        return await communication
    except asyncio.CancelledError:
        await terminate_process_tree(process)
        await asyncio.shield(communication)
        raise


def _find_downloaded_videos(media_dir: Path) -> list[Path]:
    root = media_dir.resolve()
    files = []
    for path in media_dir.rglob("*"):
        try:
            if path.is_symlink() or not path.is_file() or path.suffix.lower() not in VIDEO_EXTENSIONS:
                continue
            resolved = path.resolve(strict=True)
            if resolved.is_relative_to(root):
                files.append(resolved)
        except OSError:
            continue
    return files


def _write_video_archives(
    videos: list[Path],
    output_dir: Path,
    max_file_size_bytes: int,
    minimum_free_bytes: int,
) -> tuple[list[Path], int]:
    """Build ZIP parts below the Telegram size limit; return parts and skipped count."""
    reserve = min(1024 * 1024, max(64 * 1024, max_file_size_bytes // 50))
    archive_budget = max(1, max_file_size_bytes - reserve)
    chunks: list[list[Path]] = []
    current: list[Path] = []
    estimated_size = 0
    skipped = 0

    for video in videos:
        size = video.stat().st_size
        estimate = size + 4096  # ZIP local header, central directory and filename.
        if size > archive_budget:
            skipped += 1
            continue
        if current and estimated_size + estimate > archive_budget:
            chunks.append(current)
            current = []
            estimated_size = 0
        current.append(video)
        estimated_size += estimate

    if current:
        chunks.append(current)

    archives: list[Path] = []
    for part_number, chunk in enumerate(chunks, start=1):
        archive_path = output_dir / f"x-profile-videos-part-{part_number:03d}.zip"
        required_space = sum(video.stat().st_size for video in chunk) + 1024 * 1024
        try:
            free_space = shutil.disk_usage(output_dir).free
        except OSError as exc:
            raise RuntimeError("Cannot verify free storage before packaging X profile videos") from exc
        if minimum_free_bytes and free_space < minimum_free_bytes + required_space:
            raise RuntimeError(
                "Not enough free storage to package the X profile videos while preserving "
                f"the configured {minimum_free_bytes // (1024 * 1024)} MB reserve."
            )

        try:
            with zipfile.ZipFile(archive_path, "w", compression=zipfile.ZIP_STORED, allowZip64=True) as archive:
                for index, video in enumerate(chunk, start=1):
                    archive.write(video, arcname=f"{index:04d}_{video.name}")
            if archive_path.stat().st_size > max_file_size_bytes:
                raise RuntimeError(
                    "A profile video archive exceeded the configured Telegram upload-size limit"
                )
        except Exception:
            archive_path.unlink(missing_ok=True)
            raise

        archives.append(archive_path)
        # The ZIP contains the original video bytes (ZIP_STORED); remove source
        # files only after a complete, size-verified archive exists.
        for video in chunk:
            video.unlink(missing_ok=True)

    return archives, skipped


def is_x_status_url(url: str) -> bool:
    """Recognize a single X/Twitter status URL."""
    try:
        parsed = urlparse(url)
        host = (parsed.hostname or "").lower()
        if parsed.scheme not in {"http", "https"} or host not in X_HOSTS:
            return False
        parts = [part for part in parsed.path.split("/") if part]
        index = parts.index("status")
        return index + 1 < len(parts) and parts[index + 1].isdigit()
    except (ValueError, TypeError):
        return False


def _find_downloaded_status_media(media_dir: Path) -> list[Path]:
    root = media_dir.resolve()
    allowed = VIDEO_EXTENSIONS | {
        ".jpg", ".jpeg", ".png", ".gif", ".webp", ".avif", ".heic",
    }
    found = []
    for path in media_dir.rglob("*"):
        try:
            if path.is_symlink() or not path.is_file() or path.suffix.lower() not in allowed:
                continue
            resolved = path.resolve(strict=True)
            if resolved.is_relative_to(root) and resolved.stat().st_size > 0:
                found.append(resolved)
        except OSError:
            continue
    def natural_key(path: Path):
        return [int(part) if part.isdigit() else part.casefold()
                for part in re.split(r"(\d+)", path.name)]
    return sorted(found, key=natural_key)


async def download_x_status_media(
    url: str,
    output_dir: Path,
    *,
    max_file_size_bytes: int,
    timeout_seconds: int,
    minimum_free_disk_mb: int = 0,
    cookies_file: str | Path | None = None,
    proxy_url: str = "",
) -> tuple[list[Path], str]:
    """Download every image/video attached to one X status with gallery-dl."""
    if not is_x_status_url(url):
        raise ValueError("A single X status URL is required")
    if max_file_size_bytes <= 0:
        raise ValueError("The configured maximum upload size must be positive")

    executable = shutil.which("gallery-dl")
    if not executable:
        raise RuntimeError("gallery-dl is not installed in this bot image")

    output_dir.mkdir(parents=True, exist_ok=True)
    media_dir = output_dir / "x-status-source"
    media_dir.mkdir(parents=True, exist_ok=True)
    media_filter = (
        "extension in ('jpg', 'jpeg', 'png', 'gif', 'webp', 'avif', 'heic', "
        "'mp4', 'm4v', 'mov', 'webm', 'mkv')"
    )
    command = [
        executable,
        "--quiet",
        "--no-input",
        "--config-ignore",
        "--directory",
        str(media_dir),
        "--filesize-max",
        str(max_file_size_bytes),
        "--filter",
        media_filter,
        # X can mark individual media as unavailable (including geo-restricted
        # media). Ask gallery-dl to attempt those media URLs when it can.
        "--option",
        "extractor.twitter.unavailable=true",
    ]
    if proxy_url:
        command.extend(["--proxy", proxy_url])
    temp_cookie_path: Path | None = None
    if cookies_file:
        source_cookie_path = Path(cookies_file).expanduser()
        if not source_cookie_path.is_file():
            raise RuntimeError("The configured X cookies file does not exist or is not a file.")
        fd, temp_cookie_name = tempfile.mkstemp(
            prefix=".x-status-cookies-",
            suffix=".txt",
            dir=output_dir,
        )
        os.close(fd)
        temp_cookie_path = Path(temp_cookie_name)
        try:
            shutil.copyfile(source_cookie_path, temp_cookie_path)
            os.chmod(temp_cookie_path, 0o600)
        except Exception:
            temp_cookie_path.unlink(missing_ok=True)
            raise
        command.extend(["--cookies", str(temp_cookie_path)])

    command.append(url)
    try:
        process = await asyncio.create_subprocess_exec(
            *command,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
            start_new_session=True,
            env=subprocess_env_without_proxy_pool(),
        )
        minimum_free_bytes = max(0, minimum_free_disk_mb) * 1024 * 1024
        stdout, stderr = await _communicate_with_storage_guard(
            process,
            media_dir,
            timeout_seconds,
            minimum_free_bytes,
        )

        media = _find_downloaded_status_media(media_dir)
        diagnostics = redact_proxy_credentials(
            stderr.decode("utf-8", errors="replace").strip(), proxy_url
        )
        if process.returncode != 0:
            detail = diagnostics[-800:] if diagnostics else f"gallery-dl exited with code {process.returncode}"
            raise RuntimeError(
                "X media extraction did not complete. Check that the configured "
                f"X session can view this post. Details: {detail}"
            )
        if not media:
            restricted_markers = (
                "local regulations",
                "withheld in",
                "not available in your country",
                "geo-restricted",
            )
            if any(marker in diagnostics.casefold() for marker in restricted_markers):
                raise RuntimeError(
                    "X reports that this post or its media is restricted in the "
                    "current region/account. gallery-dl's unavailable-media option "
                    "was attempted, but X did not provide downloadable media."
                )
            detail = diagnostics[-800:] if diagnostics else "gallery-dl returned no media."
            raise RuntimeError(
                f"No downloadable images or videos were found in this X post. Details: {detail}"
            )
        total_size = sum(path.stat().st_size for path in media)
        if total_size > max_file_size_bytes:
            raise RuntimeError(
                f"Combined X post media exceeds the configured "
                f"{max_file_size_bytes // (1024 * 1024)} MB limit"
            )
        path_parts = [part for part in urlparse(url).path.split("/") if part]
        status_index = path_parts.index("status")
        status_id = path_parts[status_index + 1]
        return media, f"X post {status_id}"
    finally:
        if temp_cookie_path is not None:
            temp_cookie_path.unlink(missing_ok=True)


async def download_x_profile_video_archives(
    url: str,
    output_dir: Path,
    *,
    max_file_size_bytes: int,
    timeout_seconds: int,
    minimum_free_disk_mb: int = 0,
    cookies_file: str | Path | None = None,
    proxy_url: str = "",
) -> tuple[list[Path], int, int]:
    """Download a public X profile's video-only Media timeline into size-bounded ZIP parts."""
    if not is_x_profile_url(url):
        raise ValueError("A public X profile URL is required")
    if max_file_size_bytes <= 0:
        raise ValueError("The configured maximum upload size must be positive")

    executable = shutil.which("gallery-dl")
    if not executable:
        raise RuntimeError("gallery-dl is not installed in this bot image")

    output_dir.mkdir(parents=True, exist_ok=True)
    media_dir = output_dir / "x-profile-source"
    media_dir.mkdir(parents=True, exist_ok=True)
    media_url = normalize_x_profile_media_url(url)
    video_filter = "extension in ('mp4', 'm4v', 'mov', 'webm', 'mkv')"
    command = [
        executable,
        "--quiet",
        "--no-input",
        "--config-ignore",
        "--directory",
        str(media_dir),
        "--filesize-max",
        str(max_file_size_bytes),
        "--filter",
        video_filter,
    ]
    if proxy_url:
        command.extend(["--proxy", proxy_url])
    temp_cookie_path: Path | None = None
    try:
        if cookies_file:
            source_cookie_path = Path(cookies_file).expanduser()
            if not source_cookie_path.is_file():
                raise RuntimeError("The configured X cookies file does not exist or is not a file.")
            fd, temp_cookie_name = tempfile.mkstemp(
                prefix=".x-profile-cookies-",
                suffix=".txt",
                dir=output_dir,
            )
            os.close(fd)
            temp_cookie_path = Path(temp_cookie_name)
            try:
                shutil.copyfile(source_cookie_path, temp_cookie_path)
                os.chmod(temp_cookie_path, 0o600)
            except Exception:
                temp_cookie_path.unlink(missing_ok=True)
                raise
            command.extend(["--cookies", str(temp_cookie_path)])
        command.append(media_url)

        process = await asyncio.create_subprocess_exec(
            *command,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
            start_new_session=True,
            env=subprocess_env_without_proxy_pool(),
        )
        minimum_free_bytes = max(0, minimum_free_disk_mb) * 1024 * 1024
        stdout, stderr = await _communicate_with_storage_guard(
            process, media_dir, timeout_seconds, minimum_free_bytes
        )

        videos = _find_downloaded_videos(media_dir)
        if process.returncode != 0 and not videos:
            details = redact_proxy_credentials(
                stderr.decode("utf-8", errors="replace").strip(), proxy_url
            )
            raise RuntimeError(
                "X profile video download failed: "
                + (details[-1200:] if details else f"gallery-dl exited with code {process.returncode}")
            )
        if process.returncode != 0 and videos:
            logger.warning(
                "gallery-dl partially downloaded %s X profile video(s): %s",
                len(videos),
                redact_proxy_credentials(
                    stderr.decode("utf-8", errors="replace"), proxy_url
                )[-1000:],
            )

        if not videos:
            raise RuntimeError(
                "No downloadable videos were found in this X profile's Media tab. "
                "The profile may be private, empty, rate-limited, or its posts may be unavailable."
            )

        archives, skipped_count = _write_video_archives(
            videos, output_dir, max_file_size_bytes, minimum_free_bytes
        )
        if not archives:
            raise RuntimeError(
                f"Found {len(videos)} video(s), but all exceed the configured "
                f"{max_file_size_bytes // (1024 * 1024)} MB Telegram upload limit."
            )
        return archives, len(videos) - skipped_count, skipped_count
    finally:
        if temp_cookie_path is not None:
            temp_cookie_path.unlink(missing_ok=True)
