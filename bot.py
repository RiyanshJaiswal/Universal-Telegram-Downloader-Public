from __future__ import annotations

import asyncio
from contextlib import ExitStack
import html
import hashlib
import logging
import math
import json
from datetime import datetime
import os
import shutil
import tempfile
import time
import uuid
from pathlib import Path
from types import SimpleNamespace
from zoneinfo import ZoneInfo
from urllib.parse import urlparse
from oci_usage import fetch_oci_usage_snapshot, format_oci_usage_section

from telegram import ForceReply, BotCommand, InlineKeyboardButton, InlineKeyboardMarkup, InputMediaDocument, InputMediaPhoto, InputMediaVideo, Update
from telegram.constants import ChatAction, ParseMode
from telegram.error import TelegramError
from telegram.ext import Application, CallbackQueryHandler, CommandHandler, ContextTypes, MessageHandler, filters

from config import is_telegram_user_allowed, load_settings
from download_proxy import proxy_url_for_target
from proxy_domain_store import ProxyDomainStore
from downloader import MIN_LIVE_RECORDING_SECONDS, URL_RE, Downloader, DownloadResult, LiveJob, classify_download_network_error
from x_downloader import download_x_profile_video_archives, download_x_status_media, is_x_profile_url, is_x_status_url
from live_job_store import LiveJobStore
from live_job_retention import prune_expired_failed_jobs
from gofile_resolver import download_gofile_robust
from host_downloaders import download_special_host
from turbo_downloader import download_turbo, is_turbo_url
from process_utils import communicate_with_timeout
from partial_delivery import prepare_partial_uploads
from storage_guard import StorageGuardError, require_minimum_free_space
from url_security import UnsafeURL, validate_public_http_url
from recording_scheduler import RecordingScheduler, WATCH_SECONDS, parse_schedule
from download_queue import DownloadQueue
from deploy_guard import DeployGuard
from telegram_progress import ProgressEditLimiter

logging.basicConfig(format="%(asctime)s - %(name)s - %(levelname)s - %(message)s", level=logging.INFO)
# Telegram Bot API URLs contain the bot token in the URL path. Keep transport
# request logs above INFO so credentials are never written to container logs.
logging.getLogger("httpx").setLevel(logging.WARNING)
logging.getLogger("httpcore").setLevel(logging.WARNING)
logger = logging.getLogger(__name__)

settings = load_settings()
Path(settings.temp_root).expanduser().mkdir(parents=True, exist_ok=True)
downloader = Downloader(
    settings.download_timeout_seconds,
    settings.default_user_agent,
    settings.max_file_size_mb,
    settings.temp_root,
    settings.x_cookies_file,
    threads_cookies_file=settings.threads_cookies_file,
    proxy_urls=settings.download_proxy_urls,
    proxy_domains=settings.download_proxy_domains,
)
if settings.download_proxy_urls and settings.download_proxy_domains:
    logger.info(
        "Download proxy pool enabled: %d proxies for domains %s",
        len(settings.download_proxy_urls),
        ", ".join(settings.download_proxy_domains),
    )
elif settings.download_proxy_urls:
    logger.warning(
        "DOWNLOAD_PROXY_URLS is set but DOWNLOAD_PROXY_DOMAINS is empty; "
        "downloads will stay direct."
    )
proxy_domain_store = ProxyDomainStore(
    Path(settings.temp_root) / "proxy_domains.json", settings.download_proxy_domains
)
downloader.proxy_domains = proxy_domain_store.domains
live_job_store = LiveJobStore(Path(settings.temp_root) / "live_jobs.sqlite3")
semaphore = asyncio.Semaphore(settings.max_concurrent_downloads)
live_semaphore = asyncio.Semaphore(settings.max_concurrent_live_recordings)
active_live_jobs: dict[str, tuple[LiveJob, int]] = {}
live_status_messages: dict[str, object] = {}
live_tasks: dict[str, asyncio.Task] = {}
# request token -> (URL, owning Telegram user ID, creation monotonic time)
pending_live: dict[str, tuple[str, int, float]] = {}
active_download_tasks: dict[int, set[asyncio.Task]] = {}
starting_live_tasks: dict[int, set[asyncio.Task]] = {}
stop_partial_delivery_tasks: set[asyncio.Task] = set()
partial_delivery_in_progress: set[asyncio.Task] = set()
PROGRESS_UPDATE_INTERVAL_SECONDS = 10
LIVE_STATUS_UPDATE_INTERVAL_SECONDS = PROGRESS_UPDATE_INTERVAL_SECONDS
progress_edit_limiter = ProgressEditLimiter()
INDIA_TIMEZONE = ZoneInfo("Asia/Kolkata")
download_queue = DownloadQueue(settings.max_concurrent_downloads)
deploy_guard = DeployGuard(settings.temp_root)


class GuardedApplication(Application):
    async def process_update(self, update):
        lease = deploy_guard.acquire()
        if lease is None:
            try:
                if getattr(update, 'callback_query', None):
                    await update.callback_query.answer('Bot is restarting. Please try again shortly.', show_alert=True)
                elif getattr(update, 'effective_message', None):
                    await update.effective_message.reply_text('Bot is restarting. Please resend your request shortly.')
            except TelegramError:
                pass
            return
        try:
            await super().process_update(update)
        finally:
            deploy_guard.release(lease)


async def guarded_startup_recovery(application):
    while (lease := deploy_guard.acquire()) is None:
        await asyncio.sleep(1)
    try:
        await startup_recovery(application)
    finally:
        deploy_guard.release(lease)


def format_live_elapsed(seconds: float) -> str:
    total_seconds = max(0, int(seconds))
    hours, remainder = divmod(total_seconds, 3600)
    minutes, secs = divmod(remainder, 60)
    if hours:
        human = f"{hours} hr {minutes} min {secs} sec"
    elif minutes:
        human = f"{minutes} min {secs} sec"
    else:
        human = f"{secs} sec"
    return f"{hours:02d}:{minutes:02d}:{secs:02d} ({human})"


def _moving_progress_bar(frame: int, width: int = 10) -> str:
    position = max(0, frame) % width
    return "".join("🟩" if position <= i < min(position + 3, width) else "⬛" for i in range(width))


def _measured_progress_bar(percent: float, width: int = 10) -> str:
    filled = min(width, max(0, round(percent * width / 100)))
    return "🟩" * filled + "⬛" * (width - filled)


def format_transfer_stage(
    stage: str, total_bytes: int = 0, *,
    elapsed_seconds: float = 0.0, frame: int = 0,
) -> str:
    """Don't invent upload percentage or ETA where the Bot API gives none."""
    labels = {
        "stopping": ("⏹", "Stopping recorder"),
        "processing": ("⚙️", "Processing media"),
        "finalizing": ("🎞", "Finalizing recording"),
        "uploading": ("📤", "Uploading to Telegram"),
    }
    symbol, title = labels[stage]
    minutes, seconds = divmod(max(0, int(elapsed_seconds)), 60)
    following = "Completed" if stage == "uploading" else "Uploading to Telegram → Completed"
    return (
        f"{symbol} <b>{title}...</b>  <code>LIVE</code>\n\n"
        f"{_moving_progress_bar(frame)}\n\n"
        f"📦 <b>File size:</b> <code>{max(0, total_bytes) / (1024 * 1024):.1f} MB</code>\n"
        f"⏱ <b>Elapsed:</b> <code>{minutes:02d}:{seconds:02d}</code>\n"
        f"⚙️ <b>Status:</b> {html.escape(title)}\n\n"
        f"Next: {following}"
    )


def _live_recorded_bytes(job: LiveJob) -> int:
    try:
        return max(0, (job.output_dir / "live.ts").stat().st_size)
    except OSError:
        return 0


def live_recording_status_text(
    job: LiveJob,
    started_at: datetime,
    started_monotonic: float,
    *,
    now_monotonic: float | None = None,
    capture_speed: float | None = None,
) -> str:
    now = time.monotonic() if now_monotonic is None else now_monotonic
    timestamp = started_at.astimezone(INDIA_TIMEZONE).strftime("%d %b %Y, %I:%M:%S %p IST")
    elapsed_seconds = max(0.0, now - started_monotonic)
    elapsed = format_live_elapsed(elapsed_seconds)
    recorded = _live_recorded_bytes(job)
    # The percentage is ONLY usage of the file-size cap, not stream completion.
    cap = max(1, downloader.max_file_size_bytes - 2 * 1024 * 1024)
    usage_percent = min(100.0, recorded * 100 / cap)
    speed = max(0.0, capture_speed if capture_speed is not None else recorded / max(1.0, elapsed_seconds))
    return (
        "🔴 <b>Live recording in progress</b>\n\n"
        f"🕒 Started: <code>{html.escape(timestamp)}</code>\n"
        f"⏱ Duration: <code>{html.escape(elapsed)}</code>\n"
        f"🎞 Quality: <b>{html.escape(job.quality)}</b>\n\n"
        f"📦 <b>Recorded:</b> <code>{recorded / (1024 * 1024):.1f} MB</code>\n"
        f"📥 <b>Capture speed:</b> <code>{speed / (1024 * 1024):.2f} MB/s</code>\n"
        f"💾 <b>Storage limit used:</b> {usage_percent:.1f}%\n"
        f"{_measured_progress_bar(usage_percent)}\n\n"
        "⏳ No fixed ETA for a live stream.\n"
        "Press <b>Stop Recording</b> whenever you want to finish."
    )


async def watch_transfer_stage(
    status, stop_event: asyncio.Event, stage: str, total_bytes: int = 0,
    *, interval: float = PROGRESS_UPDATE_INTERVAL_SECONDS,
) -> None:
    started = time.monotonic()
    frame = 0
    while not stop_event.is_set():
        try:
            await progress_edit_limiter.try_edit(
                status, format_transfer_stage(
                    stage, total_bytes, elapsed_seconds=time.monotonic()-started, frame=frame
                ),
                parse_mode=ParseMode.HTML,
            )
        except TelegramError:
            logger.debug("Could not refresh %s progress", stage, exc_info=True)
        frame += 1
        try:
            await asyncio.wait_for(stop_event.wait(), timeout=interval)
        except asyncio.TimeoutError:
            pass


def live_recording_keyboard(job_id: str) -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup([[
        InlineKeyboardButton("⏹ Stop Recording", callback_data=f"stop:{job_id}")
    ]])


async def update_live_recording_status(
    job: LiveJob,
    status,
    started_at: datetime,
    started_monotonic: float,
    stop_event: asyncio.Event,
    *,
    interval: float = LIVE_STATUS_UPDATE_INTERVAL_SECONDS,
) -> None:
    previous_bytes = _live_recorded_bytes(job)
    previous_time = time.monotonic()
    while not stop_event.is_set():
        if job.stop_requested or job.process is None or job.process.returncode is not None:
            return
        try:
            await asyncio.wait_for(stop_event.wait(), timeout=interval)
        except asyncio.TimeoutError:
            pass

        if stop_event.is_set() or job.stop_requested or job.process is None or job.process.returncode is not None:
            return
        now = time.monotonic()
        current_bytes = _live_recorded_bytes(job)
        speed = max(0, current_bytes-previous_bytes) / max(.001, now-previous_time)
        previous_bytes, previous_time = current_bytes, now
        try:
            await progress_edit_limiter.try_edit(
                status, live_recording_status_text(
                    job, started_at, started_monotonic,
                    now_monotonic=now, capture_speed=speed,
                ),
                reply_markup=live_recording_keyboard(job.job_id),
                parse_mode=ParseMode.HTML,
            )
        except TelegramError:
            logger.warning("Could not refresh live recording status for job %s", job.job_id, exc_info=True)


def video_dimensions_from_probe(probe_data: dict) -> tuple[int, int] | None:
    """Return display-oriented video dimensions from ffprobe JSON.

    Sample aspect ratio and rotation metadata are applied so Telegram receives
    the dimensions viewers should use, rather than only the coded frame size.
    """
    streams = probe_data.get("streams") if isinstance(probe_data, dict) else None
    if not isinstance(streams, list):
        return None
    stream = next(
        (
            item for item in streams
            if isinstance(item, dict)
            and isinstance(item.get("width"), int)
            and isinstance(item.get("height"), int)
            and item["width"] > 0
            and item["height"] > 0
        ),
        None,
    )
    if stream is None:
        return None

    width, height = stream["width"], stream["height"]

    sample_aspect_ratio = stream.get("sample_aspect_ratio")
    if isinstance(sample_aspect_ratio, str) and ":" in sample_aspect_ratio:
        numerator, denominator = sample_aspect_ratio.split(":", 1)
        try:
            sar_num, sar_den = int(numerator), int(denominator)
            if sar_num > 0 and sar_den > 0:
                width = max(1, int(round(width * sar_num / sar_den)))
        except (TypeError, ValueError, ZeroDivisionError):
            pass

    rotation = None
    for side_data in stream.get("side_data_list", []):
        if isinstance(side_data, dict) and side_data.get("rotation") is not None:
            rotation = side_data["rotation"]
            break
    if rotation is None:
        tags = stream.get("tags")
        if isinstance(tags, dict):
            rotation = tags.get("rotate")

    if rotation is not None:
        try:
            rotation_degrees = round(float(rotation)) % 180
        except (TypeError, ValueError, OverflowError):
            rotation_degrees = 0
        if rotation_degrees == 90:
            width, height = height, width

    return width, height


async def get_video_display_dimensions(path: Path) -> tuple[int, int] | None:
    """Probe a file's display dimensions; omit hints when ffprobe is unavailable."""
    ffprobe = shutil.which("ffprobe")
    if not ffprobe:
        return None
    try:
        proc = await asyncio.create_subprocess_exec(
            ffprobe,
            "-v", "error",
            "-select_streams", "v:0",
            "-show_entries",
            "stream=width,height,sample_aspect_ratio:stream_tags=rotate:stream_side_data=rotation",
            "-of", "json",
            str(path),
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
            start_new_session=(os.name != "nt"),
        )
        stdout, _ = await communicate_with_timeout(proc, 15, "Video aspect-ratio probe")
        if proc.returncode != 0:
            return None
        return video_dimensions_from_probe(json.loads(stdout.decode("utf-8", errors="replace") or "{}"))
    except (OSError, TimeoutError, json.JSONDecodeError, TypeError, ValueError):
        logger.debug("Could not determine display dimensions for %s", path.name, exc_info=True)
        return None


def format_download_progress(data: dict) -> str | None:
    downloaded = max(0, int(data.get("downloaded_bytes") or 0))
    total = max(0, int(data.get("total_bytes") or 0))
    speed = max(0.0, float(data.get("speed") or 0))
    eta = data.get("eta")
    downloaded_mb = downloaded / (1024 * 1024)
    speed_mb = speed / (1024 * 1024)
    if total:
        percent = min(100.0, downloaded * 100 / total)
        total_mb = total / (1024 * 1024)
        if eta is None and speed > 0:
            eta = int(max(0, total - downloaded) / speed)
        eta_text = f"{int(eta) // 60:02d}:{int(eta) % 60:02d}" if eta is not None else "Calculating..."
        filled = min(10, max(0, round(percent / 10)))
        bar = "🟩" * filled + "⬛" * (10 - filled)
        return (
            "⏬ <b>Downloading video...</b>  <code>LIVE</code>\n\n"
            f"<b>{percent:.1f}%</b>\n{bar}\n\n"
            f"📥 <b>Download speed</b>     ⏱ <b>Time remaining</b>\n"
            f"<code>{speed_mb:.2f} MB/s</code>             <code>{eta_text}</code>\n\n"
            f"📦 <b>Downloaded</b>          ⚙️ <b>Status</b>\n"
            f"<code>{downloaded_mb:.1f} / {total_mb:.1f} MB</code>       <b>Downloading</b>\n\n"
            "Next: Processing → Uploading to Telegram → Completed"
        )
    return (
        "⏬ <b>Downloading video...</b>  <code>LIVE</code>\n\n"
        f"📥 Speed: <code>{speed_mb:.2f} MB/s</code>\n"
        f"📦 Downloaded: <code>{downloaded_mb:.1f} MB</code>\n"
        "⏱ ETA: <i>Calculating total size...</i>"
    )


def _workspace_transfer_bytes(root: Path) -> int:
    if not root.is_dir():
        return 0
    total = 0
    for path in root.rglob("*"):
        try:
            if path.is_symlink() or not path.is_file():
                continue
            if path.suffix.lower() in {".json", ".sqlite3", ".log", ".txt"}:
                continue
            total += max(0, path.stat().st_size)
        except OSError:
            continue
    return total


def format_download_activity(
    downloaded_bytes: int, *, elapsed_seconds: float, frame: int, speed: float = 0.0,
) -> str:
    minutes, seconds = divmod(max(0, int(elapsed_seconds)), 60)
    return (
        "⏬ <b>Downloading media...</b>  <code>LIVE</code>\n\n"
        f"{_moving_progress_bar(frame)}\n\n"
        f"📦 <b>Data on server:</b> <code>{max(0, downloaded_bytes)/(1024*1024):.1f} MB</code>\n"
        f"📥 <b>Transfer activity:</b> <code>{max(0, speed)/(1024*1024):.2f} MB/s</code>\n"
        f"⏱ <b>Elapsed:</b> <code>{minutes:02d}:{seconds:02d}</code>\n"
        "⏱ <b>ETA:</b> Unknown (total size not supplied)\n"
        "⚙️ <b>Status:</b> Downloading\n\n"
        "Next: Processing → Uploading to Telegram → Completed"
    )


async def watch_download_progress(
    progress_file: Path, status, stop_event: asyncio.Event,
    workspace: Path | None = None, *, interval: float = PROGRESS_UPDATE_INTERVAL_SECONDS,
) -> None:
    last_text = None
    started = time.monotonic()
    previous_time = started
    previous_bytes = 0
    frame = 0
    while not stop_event.is_set():
        now = time.monotonic()
        text = None
        try:
            if progress_file.is_file():
                text = format_download_progress(
                    json.loads(progress_file.read_text(encoding="utf-8"))
                )
        except (OSError, ValueError, TypeError):
            logger.debug("Could not read download progress snapshot", exc_info=True)
        if not text:
            size = _workspace_transfer_bytes(workspace) if workspace is not None else 0
            speed = max(0, size-previous_bytes) / max(.001, now-previous_time)
            previous_bytes, previous_time = size, now
            text = format_download_activity(
                size, elapsed_seconds=now-started, frame=frame, speed=speed
            )
        if text != last_text:
            try:
                if await progress_edit_limiter.try_edit(status, text, parse_mode=ParseMode.HTML):
                    last_text = text
            except TelegramError:
                logger.debug("Could not refresh download progress message", exc_info=True)
        frame += 1
        try:
            await asyncio.wait_for(stop_event.wait(), timeout=interval)
        except asyncio.TimeoutError:
            pass


def human_mb(path: Path) -> float:
    return path.stat().st_size / (1024 * 1024)


async def is_video_file(path: Path) -> bool:
    if path.suffix.lower() not in {".mp4", ".m4v", ".mov", ".webm", ".mkv", ".avi", ".ts"}:
        return False
    ffprobe = shutil.which("ffprobe")
    if not ffprobe:
        return path.suffix.lower() in {".mp4", ".m4v", ".mov", ".webm"}
    try:
        proc = await asyncio.create_subprocess_exec(
            ffprobe,
            "-v", "error",
            "-select_streams", "v:0",
            "-show_entries", "stream=codec_type",
            "-of", "default=nw=1:nk=1",
            str(path),
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
            start_new_session=(os.name != "nt"),
        )
        stdout, _ = await communicate_with_timeout(proc, 15, "Video type detection")
        return proc.returncode == 0 and b"video" in stdout.lower()
    except (OSError, TimeoutError):
        return path.suffix.lower() in {".mp4", ".m4v", ".mov", ".webm"}


async def _prepare_telegram_photo(path: Path) -> Path:
    """Convert WebP images to JPEG so Telegram can send them as visible photos."""
    if path.suffix.lower() != ".webp":
        return path
    ffmpeg = shutil.which("ffmpeg")
    if not ffmpeg:
        raise RuntimeError("FFmpeg is required to send WebP images as Telegram photos")
    converted = path.with_name(f"{path.stem}.telegram.jpg")
    proc = await asyncio.create_subprocess_exec(
        ffmpeg, "-nostdin", "-v", "error", "-y", "-i", str(path),
        "-frames:v", "1", "-q:v", "2", str(converted),
        stdout=asyncio.subprocess.DEVNULL,
        stderr=asyncio.subprocess.PIPE,
        start_new_session=(os.name != "nt"),
    )
    try:
        _, stderr = await communicate_with_timeout(proc, 30, "Telegram photo conversion")
    except BaseException:
        converted.unlink(missing_ok=True)
        raise
    if proc.returncode != 0 or not converted.is_file() or converted.stat().st_size == 0:
        converted.unlink(missing_ok=True)
        detail = stderr.decode(errors="replace")[-500:] if stderr else ""
        raise RuntimeError(f"Could not prepare Threads image for Telegram: {detail}")
    return converted


def _is_photo_upload_size_error(error: TelegramError) -> bool:
    """Return True only for Telegram errors indicating the photo-size limit."""
    message = str(error).casefold()
    return any(marker in message for marker in (
        "request entity too large",
        "file is too big",
        "file is too large",
        "photo is too big",
        "photo is too large",
        "photo_invalid_dimensions",
    ))

async def send_result(
    update: Update, result: DownloadResult, status=None,
    delivered_paths: set[Path] | None = None,
    *, keep_status: bool = False,
) -> bool:
    if not update.message:
        return False
    media_paths = sorted({result.path, *result.additional_paths}, key=lambda path: path.name)
    total_size_mb = sum(path.stat().st_size for path in media_paths) / (1024 * 1024)
    size_mb = total_size_mb
    if size_mb > settings.max_file_size_mb:
        if status:
            await status.edit_text(
                f"⚠️ File reached the configured {settings.max_file_size_mb} MB limit."
            )
        raise RuntimeError(
            f"File is larger than the configured {settings.max_file_size_mb} MB Telegram upload limit"
        )
    # The Bot API does not provide a reliable upload percent. Animate activity.
    upload_stop = asyncio.Event()
    upload_task = None
    if status:
        upload_task = asyncio.create_task(
            watch_transfer_stage(
                status, upload_stop, "uploading", int(total_size_mb * 1024 * 1024)
            ),
            name="telegram-upload-progress",
        )

    # Keep captions short and escape untrusted title/engine strings before HTML parsing.
    safe_title = html.escape(str(result.title)[:650])
    safe_engine = html.escape(str(result.engine)[:80])
    if len(media_paths) > 1:
        caption = (
            f"✅ <b>{safe_title}</b>\nItems: {len(media_paths)}"
            f"\nEngine: {safe_engine}\nTotal size: {size_mb:.1f} MB"
        )
    else:
        caption = f"✅ <b>{safe_title}</b>\nEngine: {safe_engine}\nSize: {size_mb:.1f} MB"

    image_extensions = {".jpg", ".jpeg", ".png", ".webp"}
    try:
        items = []
        for path in media_paths:
            if await is_video_file(path):
                kind = "video"
            elif path.suffix.lower() in image_extensions:
                kind = "photo"
            else:
                kind = "document"
            items.append((path, kind))

        async def send_single(path: Path, kind: str, item_caption: str | None) -> None:
            if kind == "video":
                dimensions = await get_video_display_dimensions(path)
                video_kwargs = {
                    "video": None,
                    "filename": path.name,
                    "caption": item_caption,
                    "parse_mode": ParseMode.HTML if item_caption else None,
                    "supports_streaming": True,
                }
                if dimensions:
                    video_kwargs.update(width=dimensions[0], height=dimensions[1])
                with path.open("rb") as media:
                    video_kwargs["video"] = media
                    await update.message.reply_video(**video_kwargs)
            elif kind == "photo":
                photo_path = await _prepare_telegram_photo(path)
                try:
                    with photo_path.open("rb") as media:
                        await update.message.reply_photo(
                            photo=media,
                            caption=item_caption,
                            parse_mode=ParseMode.HTML if item_caption else None,
                        )
                except TelegramError as exc:
                    if not _is_photo_upload_size_error(exc):
                        raise
                    logger.info(
                        "Telegram rejected photo %s due to its photo-size limit; retrying as a document",
                        path.name,
                    )
                    with photo_path.open("rb") as media:
                        await update.message.reply_document(
                            document=media,
                            filename=photo_path.name,
                            caption=item_caption,
                            parse_mode=ParseMode.HTML if item_caption else None,
                        )
            else:
                with path.open("rb") as media:
                    await update.message.reply_document(
                        document=media,
                        filename=path.name,
                        caption=item_caption,
                        parse_mode=ParseMode.HTML if item_caption else None,
                    )

        caption_pending = True
        index = 0
        while index < len(items):
            path, kind = items[index]
            if kind == "document":
                end = index + 1
                while end < len(items) and items[end][1] == "document" and end - index < 10:
                    end += 1
                group = items[index:end]
            else:
                end = index + 1
                while end < len(items) and items[end][1] != "document" and end - index < 10:
                    end += 1
                group = items[index:end]

            if len(group) == 1:
                await send_single(group[0][0], group[0][1], caption if caption_pending else None)
                if delivered_paths is not None:
                    delivered_paths.add(group[0][0].resolve())
                caption_pending = False
            else:
                with ExitStack() as stack:
                    album = []
                    for path, item_kind in group:
                        upload_path = await _prepare_telegram_photo(path) if item_kind == "photo" else path
                        media = stack.enter_context(upload_path.open("rb"))
                        item_caption = caption if caption_pending and not album else None
                        kwargs = {
                            "media": media,
                            "filename": upload_path.name,
                            "caption": item_caption,
                            "parse_mode": ParseMode.HTML if item_caption else None,
                        }
                        if item_kind == "video":
                            dimensions = await get_video_display_dimensions(path)
                            if dimensions:
                                kwargs.update(width=dimensions[0], height=dimensions[1])
                            album.append(InputMediaVideo(**kwargs, supports_streaming=True))
                        elif item_kind == "photo":
                            album.append(InputMediaPhoto(**kwargs))
                        else:
                            album.append(InputMediaDocument(**kwargs))
                    try:
                        await update.message.reply_media_group(media=album)
                        if delivered_paths is not None:
                            delivered_paths.update(path.resolve() for path, _ in group)
                    except TelegramError as exc:
                        if not _is_photo_upload_size_error(exc) or not any(
                            item_kind == "photo" for _, item_kind in group
                        ):
                            raise
                        logger.info(
                            "Telegram rejected a media group because a photo exceeded the photo-size limit; "
                            "retrying photos as documents"
                        )
                        # The failed album is atomic. Retry its members individually so
                        # oversized photos can be sent as documents without losing videos.
                        for item_index, (item_path, item_kind) in enumerate(group):
                            item_caption = caption if caption_pending and item_index == 0 else None
                            fallback_kind = "document" if item_kind == "photo" else item_kind
                            await send_single(item_path, fallback_kind, item_caption)
                            if delivered_paths is not None:
                                delivered_paths.add(item_path.resolve())
                caption_pending = False
            index = end
    except Exception as exc:
        if "Request Entity Too Large" in str(exc) or "Request Entity Too Large" in repr(exc):
            raise RuntimeError(
                f"Telegram rejected the {size_mb:.1f} MB upload. "
                "Use a Local Bot API Server for uploads larger than 50 MB."
            ) from exc
        raise
    finally:
        upload_stop.set()
        if upload_task is not None:
            await upload_task

    # Multi-part and durable recovery callers retain the message until their
    # complete operation succeeds. Never leave a redundant completion bubble.
    if status and not keep_status:
        await _delete_transient_status(status)
    return True


async def _delete_transient_status(message):
    delete = getattr(message, "delete", None)
    if delete is None:
        return
    try:
        await delete()
    except TelegramError:
        logger.debug("Could not delete transient status message", exc_info=True)


def main_menu_keyboard() -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup([
        [InlineKeyboardButton("⬇️ Download", callback_data="menu:download"),
         InlineKeyboardButton("🎥 Live Recording", callback_data="menu:live")],
        [InlineKeyboardButton("📅 New Schedule", callback_data="menu:schedule"),
         InlineKeyboardButton("📋 My Schedules", callback_data="menu:schedules")],
        [InlineKeyboardButton("⚡ Active Tasks", callback_data="menu:tasks"),
         InlineKeyboardButton("📥 Download Queue", callback_data="menu:queue")],
        [InlineKeyboardButton("📊 Usage & Limits", callback_data="menu:usage"),
         InlineKeyboardButton("📂 Recover Recordings", callback_data="menu:recover")],
        [InlineKeyboardButton("🌐 Supported Sites", callback_data="menu:sites"),
         InlineKeyboardButton("❓ Help", callback_data="menu:help")],
        [InlineKeyboardButton("📜 Recording History", callback_data="menu:history")],
        [InlineKeyboardButton("🌐 Proxy Websites", callback_data="menu:proxy")],
        [InlineKeyboardButton("🔄 Refresh Dashboard", callback_data="menu:back")],
    ])


def submenu_keyboard() -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup([[
        InlineKeyboardButton("⬅️ Main Menu", callback_data="menu:back")
    ]])


def dashboard_counts(owner, context):
    downloads = sum(not task.done() for task in active_download_tasks.get(owner, ()))
    recordings = sum(
        job.process is not None and job.process.returncode is None
        for job, user in active_live_jobs.values() if user == owner
    )
    starting = sum(not task.done() for task in starting_live_tasks.get(owner, ()))
    scheduler = getattr(getattr(context, "application", None), "bot_data", {}).get("recording_scheduler")
    schedules = sum(row["owner"] == owner for row in scheduler.rows.values()) if scheduler else 0
    return downloads, recordings, starting, schedules


def main_menu_text(owner=None, context=None, private=False):
    text = "<b>⚡ Universal Telegram Downloader</b>\n🟢 Bot online\n\n"
    if private and is_telegram_user_allowed(owner, settings.allowed_telegram_user_ids):
        downloads, recordings, starting, schedules = dashboard_counts(owner, context)
        text += (
            "<b>Your tasks</b>\n"
            f"⬇️ Downloads (active / queued): {downloads}\n"
            f"🔴 Recording: {recordings} · Starting: {starting}\n"
            f"📅 Saved schedules: {schedules}\n\n"
        )
    return text + (
        "<b>Quick start</b>\nPaste a supported media URL or choose an option below.\n"
        "Only download or record content you have permission to save."
    )


async def start(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    if update.message:
        owner = getattr(update.effective_user, "id", None)
        private = getattr(getattr(update.message, "chat", None), "type", None) == "private"
        await update.message.reply_text(
            main_menu_text(owner, context, private),
            reply_markup=main_menu_keyboard(),
            parse_mode=ParseMode.HTML,
        )


async def server_usage_text() -> str:
    """Return account-level OCI usage only; avoid unrelated host diagnostics."""
    try:
        snapshot = await asyncio.to_thread(fetch_oci_usage_snapshot)
        return "\n".join([
            "<b>📊 Oracle Usage &amp; Limits</b>",
            "",
            *format_oci_usage_section(snapshot),
        ])
    except Exception as exc:
        logger.warning("Could not build OCI usage section (%s)", type(exc).__name__)
        return (
            "<b>📊 Oracle Usage &amp; Limits</b>\n\n"
            "<b>☁️ Oracle account usage (OCI API)</b>\n"
            "• Used / remaining: <i>Unavailable</i>\n"
            "• Check OCI credentials and read-only usage-report permission."
        )

async def menu_callback_handler(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    query = update.callback_query
    if not query or not query.data:
        return
    if query.data in {"menu:schedule", "menu:schedules"}:
        if not query.message or not is_telegram_user_allowed(query.from_user.id, settings.allowed_telegram_user_ids) or query.message.chat.type != "private":
            await query.answer("Authorized private chats only.", show_alert=True)
            return
        await query.answer()
        proxy = SimpleNamespace(message=query.message, effective_user=query.from_user)
        if query.data == "menu:schedule":
            await begin_schedule_draft(proxy, context)
        else:
            await schedules_command(proxy, context)
        return
    if query.data in {"menu:tasks", "menu:queue", "menu:recover", "menu:history", "menu:proxy"}:
        if not query.message or not is_telegram_user_allowed(query.from_user.id, settings.allowed_telegram_user_ids) or query.message.chat.type != "private":
            await query.answer("Authorized private chats only.", show_alert=True)
            return
    if query.data == "menu:usage":
        user_id = query.from_user.id if query.from_user else None
        if not is_telegram_user_allowed(user_id, settings.allowed_telegram_user_ids):
            await query.answer("You are not authorized to view account usage.", show_alert=True)
            return
    await query.answer()
    action = query.data.removeprefix("menu:")
    if action == "download":
        text = (
            "<b>⬇️ How to download</b>\n\n"
            "1. Copy a supported public media or file URL.\n"
            "2. Send the link in this chat.\n"
            "3. For supported live streams, choose the output resolution.\n"
            "4. Wait while the bot processes and sends the file."
        )
    elif action == "live":
        text = (
            "<b>🎥 Live Recording</b>\n\n"
            "1. Send an authorized supported live-stream URL.\n"
            "2. Select 480p, 720p, 1080p or original quality.\n"
            "3. Use the recording status message to monitor or stop the recording.\n\n"
            "For scheduled recording, choose New Schedule from the main menu."
        )
    elif action == "history":
        await show_recording_history(query, 0)
        return
    elif action == "proxy":
        await show_proxy_menu(query)
        return
    elif action == "recover":
        await show_recovery_list(query, 0)
        return
    elif action == "queue":
        text, keyboard = download_queue_view(query.from_user.id, 0)
        try:
            await query.edit_message_text(text, reply_markup=keyboard)
        except TelegramError as exc:
            if "not modified" not in str(exc).lower():
                raise
        return
    elif action == "tasks":
        downloads, recordings, starting, schedules = dashboard_counts(query.from_user.id, context)
        text = (
            "<b>⚡ Active Tasks</b>\n\n"
            f"⬇️ Downloads (active / queued): {downloads}\n"
            f"🔴 Active recordings: {recordings}\n"
            f"🟠 Starting recordings: {starting}\n"
            f"📅 Saved schedules: {schedules}\n\n"
            "Open the original task message for progress and available controls. "
            "/stop cancels your active tasks and schedules."
        )
        keyboard = InlineKeyboardMarkup([
            [InlineKeyboardButton("🔄 Refresh", callback_data="menu:tasks"),
             InlineKeyboardButton("📋 My Schedules", callback_data="menu:schedules")],
            [InlineKeyboardButton("⬅️ Main Menu", callback_data="menu:back")],
        ])
        try:
            await query.edit_message_text(text, reply_markup=keyboard, parse_mode=ParseMode.HTML)
        except TelegramError as exc:
            if "not modified" not in str(exc).lower():
                raise
        return
    elif action == "sites":
        text = (
            "<b>🌐 Supported sites and formats</b>\n\n"
            "• Direct video/file URLs\n• yt-dlp-supported websites\n"
            "• Pornhub (.com / .org), XHamster, XVideos and Eporner\n"
            "• XNXX, YouPorn, RedTube, SpankBang and TNAFlix (yt-dlp)\n"
            "• Tube8 and FapHouse (experimental; may fail)\n"
            "• X/Twitter posts and public profile video archives\n"
            "• Gofile files and folders\n• Bunkr files and albums\n"
            "• HLS/M3U8 and DASH/MPD\n"
            "• Public Chaturbate / Stripchat live streams"
        )
    elif action == "usage":
        text = await server_usage_text()
    elif action == "help":
        text = (
            "<b>❓ Help</b>\n\n"
            "Send a supported HTTP/HTTPS link to start. Use /start to reopen "
            "this menu or /help for usage instructions. Private, restricted, "
            "or unsupported links may fail. Use /stop to cancel downloads "
            "or stop live recordings."
        )
    elif action == "back":
        private = getattr(getattr(query.message, "chat", None), "type", None) == "private"
        text = main_menu_text(getattr(query.from_user, "id", None), context, private)
        try:
            await query.edit_message_text(
                text, reply_markup=main_menu_keyboard(), parse_mode=ParseMode.HTML,
            )
        except TelegramError as exc:
            if "not modified" not in str(exc).lower():
                raise
        return
    else:
        return
    await query.edit_message_text(
        text,
        reply_markup=submenu_keyboard(),
        parse_mode=ParseMode.HTML,
    )


def proxy_domain_key(domain: str) -> str:
    return hashlib.sha256(domain.encode("utf-8")).hexdigest()[:16]


def proxy_menu_view() -> tuple[str, InlineKeyboardMarkup]:
    domains = proxy_domain_store.domains
    lines = ["🌐 Proxy websites", "", *(f"• {domain}" for domain in domains)]
    if not domains:
        lines.append("(none)")
    if not settings.download_proxy_urls:
        lines.extend(("", "Proxy pool is not configured on the server."))
    lines.extend(("", "Tap a website to remove it, or add a new website."))
    buttons = [
        [InlineKeyboardButton(f"❌ {domain[:45]}", callback_data=f"px:remove:{proxy_domain_key(domain)}")]
        for domain in domains
    ]
    buttons.extend([
        [InlineKeyboardButton("➕ Add website", callback_data="px:add"),
         InlineKeyboardButton("🔄 Refresh", callback_data="px:list")],
        [InlineKeyboardButton("⬅️ Main Menu", callback_data="menu:back")],
    ])
    return "\n".join(lines), InlineKeyboardMarkup(buttons)


async def show_proxy_menu(query) -> None:
    text, keyboard = proxy_menu_view()
    try:
        await query.edit_message_text(text, reply_markup=keyboard)
    except TelegramError as exc:
        if "not modified" not in str(exc).lower():
            raise


async def proxy_callback(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    query = update.callback_query
    if not query or not query.data:
        return
    if (not query.message or not query.from_user or
            not is_telegram_user_allowed(query.from_user.id, settings.allowed_telegram_user_ids) or
            query.message.chat.type != "private"):
        await query.answer("Authorized private chats only.", show_alert=True)
        return
    action, _, key = query.data.partition(":")[2].partition(":")
    if action == "add":
        await query.answer()
        prompt = await query.message.reply_text(
            "Send one website domain or URL to use the download proxy (for example, x.com).",
            reply_markup=ForceReply(),
        )
        context.user_data["proxy_add_prompt"] = (prompt.message_id, time.monotonic())
        return
    if action == "list":
        await query.answer()
        await show_proxy_menu(query)
        return
    domain = next((item for item in proxy_domain_store.domains if proxy_domain_key(item) == key), None)
    if action not in {"remove", "confirm"} or not domain:
        await query.answer("Website no longer in the list. Refresh the menu.", show_alert=True)
        return
    await query.answer()
    if action == "remove":
        await query.edit_message_text(
            f"Remove {domain} from proxy websites? Future downloads will use the direct connection.",
            reply_markup=InlineKeyboardMarkup([
                [InlineKeyboardButton("✅ Remove", callback_data=f"px:confirm:{key}"),
                 InlineKeyboardButton("Cancel", callback_data="px:list")],
            ]),
        )
        return
    try:
        domains = proxy_domain_store.change("remove", domain)
    except OSError:
        logger.exception("Could not persist proxy domains")
        await query.edit_message_text("Could not save proxy websites. Check the data directory.",
                                      reply_markup=InlineKeyboardMarkup([[
                                          InlineKeyboardButton("🔄 Retry", callback_data="px:list")]]))
        return
    downloader.proxy_domains = domains
    await show_proxy_menu(query)


async def handle_proxy_add_reply(update: Update, context: ContextTypes.DEFAULT_TYPE) -> bool:
    pending = context.user_data.get("proxy_add_prompt")
    reply = getattr(update.message, "reply_to_message", None)
    if not pending or not reply or getattr(reply, "message_id", None) != pending[0]:
        return False
    context.user_data.pop("proxy_add_prompt", None)
    if time.monotonic() - pending[1] > 600:
        await update.message.reply_text("Add website prompt expired. Open /proxy again.")
        return True
    if update.message.chat.type != "private":
        return True
    try:
        domains = proxy_domain_store.change("add", update.message.text.strip())
    except (ValueError, RuntimeError) as exc:
        await update.message.reply_text(f"Invalid domain: {exc}\nTap Add website in /proxy to try again.")
        return True
    except OSError:
        logger.exception("Could not persist proxy domains")
        await update.message.reply_text("Could not save proxy websites. Check the data directory.")
        return True
    downloader.proxy_domains = domains
    text, keyboard = proxy_menu_view()
    await update.message.reply_text(text, reply_markup=keyboard)
    return True


async def proxy_command(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    """Manage target domains in an authorized private chat; never accept credentials."""
    message = update.message
    user = update.effective_user
    if not message:
        return
    if not user or not is_telegram_user_allowed(user.id, settings.allowed_telegram_user_ids) or message.chat.type != "private":
        await message.reply_text("⛔ Authorized private chats only.")
        return
    args = context.args or []
    if not args or args[0].lower() == "list":
        text, keyboard = proxy_menu_view()
        await message.reply_text(text, reply_markup=keyboard)
        return
    if len(args) != 2 or args[0].lower() not in {"add", "remove"}:
        await message.reply_text("Use /proxy add example.com, /proxy remove example.com, or /proxy list.")
        return
    try:
        domains = proxy_domain_store.change(args[0].lower(), args[1])
    except (ValueError, RuntimeError) as exc:
        await message.reply_text(f"Invalid domain: {exc}")
        return
    except OSError:
        logger.exception("Could not persist proxy domains")
        await message.reply_text("Could not save proxy websites. Check the data directory.")
        return
    downloader.proxy_domains = domains
    text, keyboard = proxy_menu_view()
    await message.reply_text(text, reply_markup=keyboard)


async def help_command(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    if update.message:
        await update.message.reply_text(
            "Supported inputs:\n"
            "• Direct video/file URLs\n"
            "• yt-dlp-supported websites\n"
            "• M3U8/HLS and DASH/MPD\n"
            "• Public Chaturbate / Stripchat live streams\n"
            "• Gofile files and folders\n"
            "• Bunkr files and albums\n"
            "• X/Twitter individual video posts\n"
            "• X/Twitter public profile video archives\n"
            "• Pornhub.com / Pornhub.org videos (yt-dlp)\n"
            "• XHamster videos (yt-dlp)\n"
            "• XVideos videos (yt-dlp)\n"
            "• Eporner videos (yt-dlp)\n"
            "• XNXX, YouPorn, RedTube, SpankBang and TNAFlix videos (yt-dlp)\n"
            "• Tube8 and FapHouse (experimental; may fail)\n"
            "• Other supported public webpage media\n\n"
            "Live output resolution: 480p / 720p / 1080p / Source size.\n"
            "Use /stop to cancel downloads or stop live recordings.\n"
            "Use /proxy to manage sites routed through the configured proxy."
        )


async def remember_recording_metadata(job_id, path, duration=None):
    # History is advisory; a metadata failure must not fail delivery.
    try:
        record = getattr(live_job_store, "record_media_metadata", None)
        if record is None:
            return
        size = Path(path).stat().st_size
        if duration is None:
            duration = await downloader._probe_media_duration(path)
        if duration is not None and (not math.isfinite(duration) or duration <= 0):
            duration = None
        record(job_id, size, duration)
    except Exception:
        logger.warning("Could not save recording history metadata", exc_info=True)


async def finish_live_job(
    job: LiveJob,
    update: Update,
    status,
    started_at: datetime | None = None,
    started_monotonic: float | None = None,
) -> None:
    started_at = started_at or datetime.now(INDIA_TIMEZONE)
    started_monotonic = time.monotonic() if started_monotonic is None else started_monotonic
    status_updates_done = asyncio.Event()
    status_update_task = asyncio.create_task(
        update_live_recording_status(job, status, started_at, started_monotonic, status_updates_done),
        name=f"live-status-{job.job_id}",
    )
    finalizing_stop = asyncio.Event()
    finalizing_animation = None
    delivered = False
    finalizing_started = False
    result: DownloadResult | None = None

    def mark_finalizing() -> None:
        nonlocal finalizing_started, finalizing_animation
        status_updates_done.set()
        status_update_task.cancel()
        live_job_store.set_state(job.job_id, "finalizing")
        finalizing_started = True
        finalizing_animation = asyncio.create_task(
            watch_transfer_stage(
                status, finalizing_stop, "finalizing", _live_recorded_bytes(job)
            ),
            name=f"live-finalizing-progress-{job.job_id}",
        )

    try:
        result = await downloader.monitor_live_recording(job, on_finalizing=mark_finalizing)
        finalizing_stop.set()
        if finalizing_animation is not None:
            await finalizing_animation
        live_job_store.set_state(job.job_id, "upload_pending", media_path=result.path)
        if not live_job_store.claim_upload(job.job_id, result.path):
            raise RuntimeError("Live recording upload is already claimed by another task")
        await remember_recording_metadata(job.job_id, result.path)
        uploaded = await send_result(update, result, status, keep_status=True)
        if not uploaded:
            raise RuntimeError("Telegram delivery was not confirmed")
        # Only mark the local files disposable after both Telegram upload and
        # the durable completion update have succeeded.
        live_job_store.set_state(job.job_id, "completed", media_path=result.path)
        delivered = True
        await _delete_transient_status(status)
        if getattr(job, "ended_early", False):
            try:
                await update.message.reply_text("ℹ️ Stream ended before the requested stop. The available partial recording was uploaded.")
            except TelegramError:
                logger.warning("Could not notify owner about early recording end")
    except Exception as exc:
        # Stop the finalization animation before showing an error; otherwise
        # a delayed progress tick can overwrite the failure message.
        finalizing_stop.set()
        if finalizing_animation is not None:
            await asyncio.gather(finalizing_animation, return_exceptions=True)
        logger.exception("Live recording/delivery failed for %s", job.source_url)
        failure_state = None
        if result is not None and result.path.is_file():
            live_job_store.set_state(
                job.job_id, "upload_pending", media_path=result.path, error=str(exc)[:2000]
            )
        else:
            # Preserve invalid or interrupted recording data for manual recovery.
            recorder_exited = job.process is not None and job.process.returncode is not None
            failure_state = (
                "failed" if getattr(job, "ended_early", False) and recorder_exited
                else "finalizing" if finalizing_started
                else "failed" if recorder_exited
                else "recording"
            )
            live_job_store.set_state(job.job_id, failure_state, error=str(exc)[:2000])
        try:
            if result is None and failure_state == "failed":
                message = (
                    "<b>Recording was too short or ended unexpectedly.</b> The partial recording and "
                    "FFmpeg log have been retained on the server. Open Recover Recordings to retry if usable.\n\n"
                )
            else:
                message = (
                    "<b>Recording could not be delivered.</b> The recording data has been retained "
                    "on the server for recovery.\n\n"
                )
            await status.edit_text(
                message + f"<code>{html.escape(str(exc)[:500])}</code>",
                parse_mode=ParseMode.HTML,
            )
        except Exception:
            logger.exception("Could not update live status")
    finally:
        status_updates_done.set()
        finalizing_stop.set()
        if finalizing_animation is not None:
            await asyncio.gather(finalizing_animation, return_exceptions=True)
        if not status_update_task.done():
            status_update_task.cancel()
        try:
            await status_update_task
        except asyncio.CancelledError:
            pass
        if job.process is not None and job.process.returncode is None:
            try:
                await downloader.stop_live_recording(job)
            except Exception:
                logger.exception("Could not stop live process during job cleanup")
        active_live_jobs.pop(job.job_id, None)
        live_tasks.pop(job.job_id, None)
        live_status_messages.pop(job.job_id, None)
        # A successful Telegram upload is the only condition that permits
        # deletion. Failed finalization/upload data remains on persistent disk.
        if delivered:
            shutil.rmtree(job.output_dir, ignore_errors=True)
        live_semaphore.release()


MAX_LIVE_UPLOAD_ATTEMPTS = 5


async def _mark_live_upload_exhausted(
    application: Application,
    record: dict,
    error: Exception | str,
) -> None:
    """Mark an unrecoverable Telegram upload as failed without deleting its media."""
    job_id = str(record["job_id"])
    detail = str(error)[:500]
    message = (
        f"⚠️ <b>Live recording upload failed after {MAX_LIVE_UPLOAD_ATTEMPTS} attempts.</b>\n"
        "The recording file and logs are kept on the server for "
        f"{settings.live_failed_job_retention_days} days, then deleted automatically.\n\n"
        f"<code>{html.escape(detail)}</code>"
    )
    live_job_store.set_state(
        job_id,
        "failed",
        media_path=record.get("media_path"),
        error=str(error)[:2000],
    )
    try:
        await application.bot.send_message(
            chat_id=record["chat_id"],
            text=message,
            parse_mode=ParseMode.HTML,
        )
    except TelegramError:
        logger.warning("Could not notify owner that live upload %s exhausted retries", job_id)


async def _deliver_stored_live_job(application: Application, record: dict) -> None:
    job_id = str(record["job_id"])
    attempts = int(record.get("upload_attempts") or 0)
    if record.get("state") in {"upload_pending", "uploading"} and attempts >= MAX_LIVE_UPLOAD_ATTEMPTS:
        await _mark_live_upload_exhausted(
            application,
            record,
            record.get("last_error") or "Telegram upload retry limit reached",
        )
        return

    output_dir = Path(record["output_dir"])
    media_path = Path(record["media_path"]) if record.get("media_path") else None

    if media_path is None or not media_path.is_file():
        expected_mp4 = output_dir / f"recording-{job_id}.mp4"
        if expected_mp4.is_file() and await is_video_file(expected_mp4):
            media_path = expected_mp4
        else:
            source = output_dir / "live.ts"
            if not source.is_file() or source.stat().st_size == 0:
                message = (
                    "A previous live recording was interrupted before usable media was written. "
                    "Its log/data folder has been retained."
                )
                live_job_store.set_state(job_id, "failed", error=message)
                try:
                    await application.bot.send_message(chat_id=record["chat_id"], text=message)
                except TelegramError:
                    logger.warning("Could not notify owner about interrupted job %s", job_id)
                return

            # Match the normal recording path's minimum-duration guard. A VM
            # restart can leave a truncated TS file; never upload a tiny clip
            # merely because FFmpeg can technically remux it.
            duration = await downloader._probe_media_duration(source)
            if duration is not None and duration < MIN_LIVE_RECORDING_SECONDS:
                message = (
                    f"A previous live recording was only {duration:.1f} seconds long. "
                    "The incomplete recording and FFmpeg log have been retained; no file was uploaded."
                )
                live_job_store.set_state(job_id, "failed", error=message)
                try:
                    await application.bot.send_message(chat_id=record["chat_id"], text=message)
                except TelegramError:
                    logger.warning("Could not notify owner about short recovered job %s", job_id)
                return

            recovery_job = LiveJob(
                job_id=job_id,
                process=None,
                output_dir=output_dir,
                source_url=record["source_url"],
                title=record["title"],
                log_path=Path(record["log_path"]),
                quality=record["quality"],
            )
            live_job_store.set_state(job_id, "finalizing")
            recovered_result = await downloader.finalize_live_recording(source, recovery_job)
            media_path = recovered_result.path

    if not media_path.is_file():
        raise FileNotFoundError(f"Recovered recording file is missing: {media_path}")

    # Also validate recovered MP4s. A crash during conversion can leave a
    # file that ffprobe recognizes but that is still shorter than the minimum.
    recovered_duration = await downloader._probe_media_duration(media_path)
    if recovered_duration is not None and recovered_duration < MIN_LIVE_RECORDING_SECONDS:
        message = (
            f"A recovered recording was only {recovered_duration:.1f} seconds long. "
            "The incomplete file has been retained; no file was uploaded."
        )
        live_job_store.set_state(job_id, "failed", media_path=media_path, error=message)
        try:
            await application.bot.send_message(chat_id=record["chat_id"], text=message)
        except TelegramError:
            logger.warning("Could not notify owner about short recovered media %s", job_id)
        return

    size_mb = human_mb(media_path)
    if size_mb > settings.max_file_size_mb:
        message = (
            f"Recovered recording is {size_mb:.1f} MB, above the configured "
            f"{settings.max_file_size_mb} MB upload limit. The file has been retained on the server."
        )
        live_job_store.set_state(job_id, "failed", media_path=media_path, error=message)
        try:
            await application.bot.send_message(chat_id=record["chat_id"], text=message)
        except TelegramError:
            logger.warning("Could not notify owner about oversized recovered job %s", job_id)
        return

    # Only reset a stale "uploading" state during startup recovery. A
    # retry worker may have fetched an old pending snapshot while another
    # worker has already claimed the current row; never overwrite that claim.
    if record.get("state") != "upload_pending":
        live_job_store.set_state(job_id, "upload_pending", media_path=media_path)
    if not live_job_store.claim_upload(job_id, media_path):
        logger.info("Live recording upload is already claimed for job %s", job_id)
        return
    await remember_recording_metadata(job_id, media_path, recovered_duration)
    safe_title = html.escape(str(record["title"])[:650])
    caption = f"✅ <b>{safe_title}</b>\nEngine: FFmpeg recovery\nSize: {size_mb:.1f} MB"
    with media_path.open("rb") as media:
        if await is_video_file(media_path):
            await application.bot.send_video(
                chat_id=record["chat_id"],
                video=media,
                filename=media_path.name,
                caption=caption,
                parse_mode=ParseMode.HTML,
                supports_streaming=True,
            )
        else:
            await application.bot.send_document(
                chat_id=record["chat_id"],
                document=media,
                filename=media_path.name,
                caption=caption,
                parse_mode=ParseMode.HTML,
            )

    live_job_store.set_state(job_id, "completed", media_path=media_path)
    shutil.rmtree(output_dir, ignore_errors=True)
    logger.info("Recovered and delivered live recording job %s", job_id)


# Serialise manual recovery to limit extra FFmpeg and upload work on small VMs.
manual_recovery_lock = asyncio.Lock()


def retained_recording_paths(record):
    """Only accept this job's real files directly inside its own storage directory."""
    root = Path(settings.temp_root).expanduser().resolve()
    folder = Path(record["output_dir"])
    if folder.is_symlink() or folder.resolve().parent != root or not folder.name.startswith("utd-live-"):
        return []
    job_id = str(record["job_id"])
    if not job_id or any(c not in "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789-_" for c in job_id):
        return []
    candidates = []
    if record.get("media_path"):
        candidates.append(Path(record["media_path"]))
    candidates += [folder / f"recording-{job_id}.mp4", folder / "recovered.mp4", folder / "live.ts"]
    paths = []
    for path in candidates:
        try:
            if (path not in paths and path.suffix.lower() in {".mp4", ".ts"}
                    and not path.is_symlink() and path.resolve().parent == folder.resolve()
                    and path.is_file() and path.stat().st_size > 0):
                paths.append(path)
        except OSError:
            continue
    return paths


async def show_recovery_list(query, page):
    rows = [(row, paths[0]) for row in live_job_store.get_failed_for_owner(query.from_user.id)
            if row["chat_id"] == query.message.chat.id and (paths := retained_recording_paths(row))]
    page = max(0, min(page, max(0, (len(rows) - 1) // 6)))
    lines = ["📂 Recover Recordings", "", "Only retained failed recordings in this private chat are shown. Retry only recordings you have permission to save.", ""]
    buttons = []
    for index, (row, path) in enumerate(rows[page * 6:page * 6 + 6], page * 6 + 1):
        title = str(row["title"]).replace("\n", " ")[:100]
        lines.append(f"{index}. {title} · {row['quality']} · {human_mb(path):.1f} MB")
        buttons.append([InlineKeyboardButton(f"📤 Recover #{index}", callback_data=f"rr:get:{row['job_id']}")])
    if not rows:
        lines.append("No retained recordings available for recovery.")
    nav = []
    if page:
        nav.append(InlineKeyboardButton("⬅️ Previous", callback_data=f"rr:page:{page-1}"))
    if (page + 1) * 6 < len(rows):
        nav.append(InlineKeyboardButton("Next ➡️", callback_data=f"rr:page:{page+1}"))
    if nav:
        buttons.append(nav)
    buttons.append([InlineKeyboardButton("🔄 Refresh", callback_data=f"rr:page:{page}"),
                    InlineKeyboardButton("⬅️ Main Menu", callback_data="menu:back")])
    try:
        await query.edit_message_text("\n".join(lines), reply_markup=InlineKeyboardMarkup(buttons))
    except TelegramError as exc:
        if "not modified" not in str(exc).lower():
            raise


async def recover_failed_recording(query, context, job_id):
    owner = query.from_user.id
    record = live_job_store.get_job(job_id)
    if (not record or record["user_id"] != owner or record["chat_id"] != query.message.chat.id
            or record["state"] != "failed" or job_id in active_live_jobs):
        await query.answer("This recording is not available for recovery.", show_alert=True)
        return
    startup = context.application.bot_data.get(RECOVERY_TASK_KEY)
    if manual_recovery_lock.locked() or live_semaphore.locked() or (startup and not startup.done()):
        await query.answer("Recovery or recording capacity is busy. Try again later.", show_alert=True)
        return
    async with manual_recovery_lock:
        await live_semaphore.acquire()
        claimed = False
        ready = None
        status = None
        try:
            paths = retained_recording_paths(record)
            if not paths or not live_job_store.claim_failed_recovery(job_id, owner):
                await query.answer("Recording is no longer available.", show_alert=True)
                return
            claimed = True
            await query.answer("Recovery started.")
            status = await query.message.reply_text("🎞 Checking retained recording...")
            valid = None
            for candidate in paths:
                try:
                    downloader._check_file_size(candidate)
                    await downloader.validate_recorded_video(candidate)
                    valid = candidate
                    break
                except (RuntimeError, OSError, TimeoutError):
                    continue
            if valid is None:
                raise RuntimeError("No retained file passed the video/duration checks.")
            if valid.suffix.lower() == ".ts":
                require_minimum_free_space(settings.temp_root, settings.min_free_disk_mb)
                job = LiveJob(job_id=job_id, process=None, output_dir=Path(record["output_dir"]),
                              source_url=record["source_url"], title=record["title"],
                              log_path=Path(record["log_path"]), quality=record["quality"], ended_early=True)
                await status.edit_text("🎞 Finalizing recovered recording...")
                converted = await downloader.finalize_live_recording(valid, job)
                await downloader.validate_recorded_video(converted.path)
                valid = converted.path
            ready = valid
            live_job_store.set_state(job_id, "upload_pending", media_path=ready)
            if not live_job_store.claim_upload(job_id, ready):
                raise RuntimeError("Recording upload is already claimed.")
            await remember_recording_metadata(job_id, ready)
            result = DownloadResult(ready, f"{record['title']} — recovered recording", "FFmpeg recovery", record["source_url"])
            proxy = SimpleNamespace(message=query.message, effective_user=query.from_user)
            if not await send_result(proxy, result, status, keep_status=True):
                raise RuntimeError("Telegram delivery was not confirmed.")
            live_job_store.set_state(job_id, "completed", media_path=ready)
            claimed = False
            await _delete_transient_status(status)
            shutil.rmtree(Path(record["output_dir"]), ignore_errors=True)
        except Exception as exc:
            logger.warning("Manual recovery failed for %s (%s)", job_id, type(exc).__name__)
            if claimed:
                current = live_job_store.get_job(job_id)
                if current and current["state"] in {"upload_pending", "uploading"} and ready is not None:
                    live_job_store.set_state(job_id, "upload_pending", media_path=ready, error=type(exc).__name__)
                    detail = "Delivery failed; the valid file is retained for automatic upload retry."
                else:
                    live_job_store.set_state(job_id, "failed", error=type(exc).__name__)
                    detail = "Recovery could not verify or convert this video. The retained files were not deleted."
                if status:
                    try:
                        await status.edit_text(detail)
                    except TelegramError:
                        pass
        finally:
            live_semaphore.release()


async def recovery_callback(update, context):
    query = update.callback_query
    if not query or not query.data or not query.message:
        return
    if query.message.chat.type != "private" or not is_telegram_user_allowed(query.from_user.id, settings.allowed_telegram_user_ids):
        await query.answer("Authorized private chats only.", show_alert=True)
        return
    try:
        _, action, value = query.data.split(":", 2)
        if action == "page":
            page = int(value)
            await query.answer()
            await show_recovery_list(query, page)
        elif action == "get":
            await recover_failed_recording(query, context, value)
        else:
            await query.answer("Invalid action.", show_alert=True)
    except ValueError:
        await query.answer("Invalid action.", show_alert=True)


async def recover_live_jobs(application: Application) -> None:
    """Recover interrupted recordings and deliver any files waiting for upload."""
    for record in live_job_store.get_recoverable():
        job_id = str(record["job_id"])
        try:
            await _deliver_stored_live_job(application, record)
        except Exception as exc:
            logger.exception("Could not recover live job %s", job_id)
            # A failed Telegram send must return to upload_pending. Do not
            # resurrect rows that were already completed or marked failed.
            latest = live_job_store.get_job(job_id)
            if latest is None:
                continue
            if (
                latest.get("state") in {"upload_pending", "uploading"}
                and int(latest.get("upload_attempts") or 0) >= MAX_LIVE_UPLOAD_ATTEMPTS
            ):
                await _mark_live_upload_exhausted(application, latest, exc)
                continue
            recovered_media = latest.get("media_path")
            media_is_ready = bool(recovered_media and Path(recovered_media).is_file())
            recovery_state = "upload_pending" if media_is_ready else "finalizing"
            live_job_store.set_state(
                job_id,
                recovery_state,
                media_path=recovered_media if media_is_ready else None,
                error=str(exc)[:2000],
            )


async def retry_pending_live_uploads(application: Application) -> None:
    """Retry durable upload-pending jobs periodically without busy looping."""
    while True:
        await asyncio.sleep(300)
        lease = deploy_guard.acquire()
        if lease is None:
            continue
        try:
            try:
                pending_jobs = live_job_store.get_pending_uploads()
            except Exception:
                logger.exception("Could not read pending live uploads from SQLite")
                continue

            for record in pending_jobs:
                try:
                    await _deliver_stored_live_job(application, record)
                except Exception as exc:
                    logger.exception("Retrying Telegram delivery failed for job %s", record["job_id"])
                    try:
                        job_id = str(record["job_id"])
                        latest = live_job_store.get_job(job_id)
                        if (
                            latest is not None
                            and latest.get("state") == "uploading"
                            and int(latest.get("upload_attempts") or 0) >= MAX_LIVE_UPLOAD_ATTEMPTS
                        ):
                            await _mark_live_upload_exhausted(application, latest, exc)
                        else:
                            live_job_store.set_state(
                                job_id,
                                "upload_pending",
                                media_path=record.get("media_path"),
                                error=str(exc)[:2000],
                            )
                    except Exception:
                        logger.exception("Could not persist retry failure for job %s", record["job_id"])
        finally:
            deploy_guard.release(lease)


RECOVERY_TASK_KEY = "live_startup_recovery_task"
RETRY_TASK_KEY = "live_upload_retry_task"
REMINDER_TASK_KEY = "schedule_expiry_reminder_task"
BACKGROUND_TASKS_STOPPED_KEY = "live_background_tasks_stopped"


async def startup_recovery(application: Application) -> None:
    """Prune old artifacts and recover unfinished jobs without blocking polling."""
    try:
        pruned_jobs = await asyncio.to_thread(
            prune_expired_failed_jobs,
            live_job_store,
            settings.temp_root,
            settings.live_failed_job_retention_days,
        )
        if pruned_jobs:
            logger.info("Pruned %s expired failed live-job artifact directories", pruned_jobs)
        await recover_live_jobs(application)
    except Exception:
        logger.exception("Startup live-job recovery failed; bot polling will continue")


async def stop_background_tasks(application: Application) -> None:
    """Cancel and await bot-owned tasks during graceful shutdown.

    This also stops active FFmpeg recorders through finish_live_job()'s finally
    block. Their durable SQLite rows and partial media are intentionally kept
    for startup recovery.
    """
    if application.bot_data.get(BACKGROUND_TASKS_STOPPED_KEY):
        return

    if os.getpid() == 1:
        try:
            SCHEDULER_DEPLOY_READY.unlink(missing_ok=True)
        except OSError:
            logger.warning("Could not clear scheduler deployment readiness")
    scheduler = application.bot_data.pop("recording_scheduler", None)
    if scheduler is not None:
        await scheduler.shutdown()

    tasks: list[asyncio.Task] = []
    tasks.extend(task for group in active_download_tasks.values() for task in group)
    recovery_task = application.bot_data.pop(RECOVERY_TASK_KEY, None)
    if recovery_task is not None:
        tasks.append(recovery_task)
    retry_task = application.bot_data.pop(RETRY_TASK_KEY, None)
    if retry_task is not None:
        tasks.append(retry_task)

    reminder_task = application.bot_data.pop(REMINDER_TASK_KEY, None)
    if reminder_task is not None:
        tasks.append(reminder_task)

    # Snapshot before cancelling; finish_live_job removes itself from live_tasks
    # when its finally block completes.
    live_task_items = list(live_tasks.items())
    tasks.extend(task for _, task in live_task_items)

    for task in set(tasks):
        if not task.done():
            task.cancel()

    if tasks:
        results = await asyncio.gather(*set(tasks), return_exceptions=True)
        for result in results:
            if isinstance(result, BaseException) and not isinstance(result, asyncio.CancelledError):
                logger.error("Background task failed during shutdown", exc_info=(type(result), result, result.__traceback__))

    # Cancelled finish tasks normally remove themselves. Drop any already-done
    # entries left behind by an unexpected exception so the next process starts
    # with clean in-memory job tracking.
    for job_id, task in live_task_items:
        if live_tasks.get(job_id) is task:
            live_tasks.pop(job_id, None)

    application.bot_data[BACKGROUND_TASKS_STOPPED_KEY] = True


async def register_bot_commands(application: Application) -> None:
    """Make /start, /help and /stop available in Telegram's command picker."""
    try:
        await application.bot.set_my_commands([
            BotCommand("start", "Open the main menu"),
            BotCommand("help", "See supported sites and instructions"),
            BotCommand("stop", "Stop your downloads or recording"),
            BotCommand("proxy", "Manage websites using the download proxy"),
            BotCommand("schedule", "Schedule an authorized live recording"),
            BotCommand("schedules", "List your recording schedules"),
            BotCommand("history", "Recording history and upload retry status"),
            BotCommand("unschedule", "Cancel a recording schedule"),
            BotCommand("cancelschedule", "Cancel unfinished schedule form"),
        ])
    except TelegramError:
        # Transient command-registration errors must not prevent bot startup.
        logger.exception("Unable to register Telegram bot commands")


# Container-local readiness proof, bound to the current PID 1 lifetime.
# Never treat a previous container's persisted data as a runtime capability.
SCHEDULER_DEPLOY_READY = Path("/tmp/utd-scheduler-deploy-v2.ready")


def _mark_scheduler_deploy_ready():
    if os.getpid() != 1 or not Path("/proc/self/stat").is_file():
        return
    start_ticks = Path("/proc/self/stat").read_text().rsplit(")", 1)[1].split()[19]
    SCHEDULER_DEPLOY_READY.write_text(start_ticks, encoding="ascii")


async def post_init(application: Application) -> None:
    deploy_guard.initialize()
    await register_bot_commands(application)
    try:
        scheduler = make_recording_scheduler(application)
        scheduler.restore()
        application.bot_data["recording_scheduler"] = scheduler
        _mark_scheduler_deploy_ready()
    except Exception:
        logger.exception("Recording scheduler unavailable; manual recording remains available")
    # Start recovery and retry workers as tracked tasks. Recovery may need to
    # finalize or upload several large recordings, so it must not delay polling.
    application.bot_data[RECOVERY_TASK_KEY] = asyncio.create_task(
        guarded_startup_recovery(application),
        name="startup-live-job-recovery",
    )
    # post_init runs before Application.start(); Application.create_task() warns
    # there and will not be joined by Application.stop(). Track a plain asyncio
    # task explicitly and await its cancellation from post_stop/post_shutdown.
    application.bot_data[RETRY_TASK_KEY] = asyncio.create_task(
        retry_pending_live_uploads(application),
        name="retry-pending-live-uploads",
    )
    application.bot_data[REMINDER_TASK_KEY] = asyncio.create_task(
        schedule_expiry_reminders(application), name="schedule-expiry-reminders"
    )


def make_recording_scheduler(application: Application) -> RecordingScheduler:
    async def probe(url):
        await validate_public_http_url(url)
        if not downloader.is_live_url(url):
            return False
        await downloader._resolve_public_stream(url)
        return True

    async def start_scheduled(row):
        lease = deploy_guard.acquire()
        if lease is None:
            return None
        try:
            message = await application.bot.send_message(
                chat_id=row["chat"], text=f"{schedule_creator_label(row['url'])}: starting authorized scheduled recording..."
            )
            update = SimpleNamespace(
                message=message, effective_user=SimpleNamespace(id=row["owner"])
            )
            return await process_live_url(update, row["url"], row["quality"])
        finally:
            deploy_guard.release(lease)

    async def notify(row, text):
        await application.bot.send_message(chat_id=row["chat"], text=text)

    async def settle(job):
        task = live_tasks.get(job.job_id)
        if task is not None:
            await asyncio.shield(task)
        record = live_job_store.get_job(job.job_id)
        if record and record["state"] in {"completed", "upload_pending", "uploading"}:
            return job.recorded_seconds
        return 0.0

    return RecordingScheduler(
        Path(settings.temp_root) / "recording_schedules.json",
        probe, start_scheduled, downloader.stop_live_recording, notify,
        lambda: not live_semaphore.locked(),
        lambda owner: is_telegram_user_allowed(owner, settings.allowed_telegram_user_ids),
        settle=settle, label=schedule_creator_label, deploy_guard=deploy_guard,
    )


async def _get_scheduler(update, context):
    if not update.message:
        return None
    owner = update.effective_user.id if update.effective_user else None
    if not is_telegram_user_allowed(owner, settings.allowed_telegram_user_ids):
        await update.message.reply_text("⛔ You are not authorized to use this bot.")
        return None
    if update.message.chat.type != "private":
        await update.message.reply_text("Recording schedules are only available in private bot chats.")
        return None
    scheduler = context.application.bot_data.get("recording_scheduler")
    if scheduler is None:
        await update.message.reply_text("Recording scheduler is currently unavailable.")
    return scheduler


def _schedule_drafts(context):
    return context.application.bot_data.setdefault("schedule_drafts", {})


async def _delete_schedule_form_message(message):
    """Best-effort cleanup of only a tracked form prompt or its consumed reply."""
    delete = getattr(message, "delete", None)
    if delete is None:
        return
    try:
        await delete()
    except TelegramError:
        logger.debug("Could not clean up schedule form message", exc_info=True)


async def _schedule_prompt(message, draft, stage, text, *, consumed=False):
    previous = draft.get("prompt_message")
    sent = await message.reply_text(text, reply_markup=ForceReply())
    draft.update(stage=stage, prompt_id=sent.message_id, prompt_message=sent,
                 touched=time.monotonic())
    # Send the next prompt first. A failed deletion must not interrupt the form.
    await _delete_schedule_form_message(previous)
    if consumed:
        await _delete_schedule_form_message(message)


def _normalize_schedule_quality(value):
    value = value.strip().lower()
    return value + "p" if value in {"480", "720", "1080"} else value


def _schedule_confirmation_text(draft):
    return (
        "📅 Review schedule\n"
        f"Creator: {schedule_creator_label(draft['url'])}\n"
        f"Start delay: {draft['delay']} min\n"
        f"Recording duration: {draft['duration']} min\n"
        f"Quality: {draft['quality']}\n"
        f"Public recording may resume after a verified partial clip; initial schedule lifetime: {WATCH_SECONDS // 86400} days.\n\n"
        "Reply CONFIRM only if you have permission to record and resume this public stream."
    )


async def begin_schedule_draft(update, context):
    if await _get_scheduler(update, context) is None:
        return
    key = (update.effective_user.id, update.message.chat.id)
    drafts = _schedule_drafts(context)
    old = drafts.get(key)
    if old and old["stage"] == "busy":
        await update.message.reply_text("Schedule form is processing. Reply to the current prompt.")
        return
    draft = {"stage": "busy", "touched": time.monotonic(),
             "prompt_message": old.get("prompt_message") if old else None}
    drafts[key] = draft
    await _schedule_prompt(update.message, draft, "url", "Step 1/5 · Reply with the authorized live stream URL. /cancelschedule to exit.")


async def cancel_schedule_draft(update, context):
    if await _get_scheduler(update, context) is None:
        return
    removed = _schedule_drafts(context).pop((update.effective_user.id, update.message.chat.id), None)
    await update.message.reply_text("Schedule form cancelled." if removed else "No unfinished schedule form.")
    if removed:
        await _delete_schedule_form_message(removed.get("prompt_message"))


async def handle_schedule_draft_text(update, context):
    if context is None or not getattr(context, "application", None) or getattr(getattr(update.message, "chat", None), "type", None) != "private":
        return False
    drafts = _schedule_drafts(context)
    key = (update.effective_user.id, update.message.chat.id)
    draft = drafts.get(key)
    if not draft:
        return False
    reply = getattr(update.message, "reply_to_message", None)
    if not reply or reply.message_id != draft.get("prompt_id"):
        return False
    if time.monotonic() - draft["touched"] > 900:
        drafts.pop(key, None)
        await update.message.reply_text("Form expired. Use /schedule again.")
        await _delete_schedule_form_message(draft.get("prompt_message"))
        await _delete_schedule_form_message(update.message)
        return True
    stage = draft["stage"]
    if stage == "busy":
        return True
    draft["stage"] = "busy"
    value = update.message.text.strip()
    try:
        if stage.startswith("edit_"):
            field = stage.removeprefix("edit_")
            scheduler = context.application.bot_data.get("recording_scheduler")
            if scheduler is None:
                raise ValueError("Scheduler unavailable.")
            if field in {"delay", "duration"}:
                minimum = 0 if field == "delay" else 1
                if not value.isascii() or not value.isdecimal() or not minimum <= int(value) <= 720:
                    raise ValueError(f"Enter a whole number from {minimum} to 720.")
                value = int(value)
            if field == "quality":
                value = _normalize_schedule_quality(value)
            if drafts.get(key) is not draft:
                return True
            scheduler.update(key[0], draft["schedule_id"], field, value.lower() if isinstance(value, str) else value)
            drafts.pop(key, None)
            text, keyboard = schedule_manage_view(scheduler, draft["schedule_id"], scheduler.rows[draft["schedule_id"]])
            await update.message.reply_text("✅ Schedule updated.\n\n" + text, reply_markup=keyboard)
            await _delete_schedule_form_message(draft.get("prompt_message"))
            await _delete_schedule_form_message(update.message)
        elif stage == "url":
            if not URL_RE.fullmatch(value) or not downloader.is_live_url(value):
                raise ValueError("Enter a supported live stream URL.")
            await validate_public_http_url(value)
            draft["url"] = value
            await _schedule_prompt(update.message, draft, "delay", "Step 2/5 · Start delay in minutes (0–720). 0 = immediately when online.", consumed=True)
        elif stage in {"delay", "duration"}:
            minimum = 0 if stage == "delay" else 1
            if not value.isascii() or not value.isdecimal() or not minimum <= int(value) <= 720:
                raise ValueError(f"Enter a whole number from {minimum} to 720.")
            draft[stage] = int(value)
            if stage == "delay":
                await _schedule_prompt(update.message, draft, "duration", "Step 3/5 · Recording duration in minutes (1–720).", consumed=True)
            else:
                await _schedule_prompt(update.message, draft, "quality", "Step 4/5 · Quality: 480, 720, 1080 or original.", consumed=True)
        elif stage == "quality":
            value = _normalize_schedule_quality(value)
            if value not in {"480p", "720p", "1080p", "original"}:
                raise ValueError("Enter 480, 720, 1080 or original.")
            draft["quality"] = value
            await _schedule_prompt(update.message, draft, "confirm",
                "Step 5/5 · " + _schedule_confirmation_text(draft), consumed=True)
        elif stage == "confirm":
            if value.lower() != "confirm":
                raise ValueError("Type CONFIRM to save or /cancelschedule to exit.")
            if drafts.get(key) is not draft:
                return True
            scheduler = context.application.bot_data.get("recording_scheduler")
            if scheduler is None:
                raise ValueError("Scheduler unavailable.")
            spec = parse_schedule([draft["url"], str(draft["delay"]), f'+{draft["duration"]}', draft["quality"], "confirm"])
            schedule_id = scheduler.add(key[0], key[1], spec)
            drafts.pop(key, None)
            await update.message.reply_text(f"✅ {schedule_creator_label(draft['url'])}: schedule saved.\nDelay: {draft['delay']} min · Duration: {draft['duration']} min · {draft['quality']}\n/schedules to manage.")
            await _delete_schedule_form_message(draft.get("prompt_message"))
            await _delete_schedule_form_message(update.message)
    except (ValueError, UnsafeURL) as exc:
        if drafts.get(key) is draft:
            await _schedule_prompt(update.message, draft, stage, str(exc) + " Try again.", consumed=True)
    except Exception:
        if drafts.get(key) is draft:
            drafts.pop(key, None)
        logger.exception("Schedule form failed")
        await update.message.reply_text("Schedule form failed. Use /schedule to try again.")
        await _delete_schedule_form_message(draft.get("prompt_message"))
        await _delete_schedule_form_message(update.message)
    return True


async def schedule_command(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    if not context.args:
        await begin_schedule_draft(update, context)
        return
    scheduler = await _get_scheduler(update, context)
    if scheduler is None:
        return
    try:
        spec = parse_schedule(context.args)
        await validate_public_http_url(spec["url"])
        if not downloader.is_live_url(spec["url"]):
            raise ValueError("Unsupported live stream URL.")
        key = scheduler.add(update.effective_user.id, update.message.chat.id, spec)
    except (ValueError, UnsafeURL) as exc:
        await update.message.reply_text(str(exc))
        return
    except Exception:
        logger.exception("Could not save recording schedule")
        await update.message.reply_text("Could not save the recording schedule.")
        return
    await update.message.reply_text(
        f"{schedule_creator_label(spec['url'])}: schedule saved. Checks every 60 seconds; starts after the selected online delay. "
        f"Cancel with /unschedule {key}. Only schedule recordings you have permission to make."
    )


def schedule_creator_label(url: str) -> str:
    """Display the saved stream username without another network request."""
    try:
        host = (urlparse(url).hostname or "").lower()
        for platform in ("chaturbate.com", "stripchat.com", "superchatlive.com"):
            if host == platform or host.endswith("." + platform):
                slug = Downloader._slug_from_url(url, platform)
                if slug and len(slug) <= 64 and all(
                    char.isascii() and (char.isalnum() or char in "_-.")
                    for char in slug
                ):
                    return f"@{slug} ({platform})"
                break
    except (ValueError, TypeError):
        pass
    return "Unknown creator"


def schedule_status(scheduler, key, row):
    captured = float(row.get("recorded_seconds", 0))
    if key in getattr(scheduler, "finalizing", set()):
        return "📤 Finalizing / uploading partial clip"
    started = getattr(scheduler, "started_at", {}).get(key)
    if row["state"] == "recording":
        if started is None:
            return "🟠 Starting recording"
        return "🔴 Recording — elapsed " + format_live_elapsed(time.monotonic() - started)
    online_since = getattr(scheduler, "online_since", {}).get(key)
    if online_since is None:
        prefix = "⏸ Waiting to resume" if captured else "⏳ Waiting"
        last_check = getattr(scheduler, "last_check", {}).get(key)
        if last_check:
            _, reason = last_check
            if reason == "public session reported, stream metadata unavailable":
                reason = "public session reported; waiting for verified stream metadata"
            return f"{prefix} — {reason}"
        return f"{prefix} — public stream unavailable or unverified"
    delay = 0 if captured and row.get("resume_public") else row["delay"]
    remaining = max(0, math.ceil(delay - (time.time() - online_since)))
    if remaining:
        mins, secs = divmod(remaining, 60)
        return f"🟢 Online — recording starts in {mins}m {secs:02d}s"
    return "🟢 Online — waiting for recording slot"


def schedule_expiry_label(row):
    expiry = datetime.fromtimestamp(row["expires"], INDIA_TIMEZONE)
    return f'Expires {expiry:%d %b}, {expiry.strftime("%I:%M %p").lstrip("0")} IST'


def schedule_progress_text(row, separator=" · "):
    duration = row.get("duration")
    if not duration:
        return ""
    captured = max(0, min(duration, row.get("recorded_seconds", 0)))
    percent = 100 * captured / duration
    filled = min(10, int(percent / 10))
    bar = "■" * filled + "□" * (10 - filled)
    return (f"Saved: {captured / 60:.1f} min{separator}Recording left: "
            f"{(duration - captured) / 60:.1f} min\n{bar} {percent:.1f}% saved")


def schedule_check_text(scheduler, key):
    check = getattr(scheduler, "last_check", {}).get(key)
    if not check:
        return "Last checked: not yet checked since startup"
    stamp = datetime.fromtimestamp(check[0], INDIA_TIMEZONE)
    return f"Last checked: {stamp:%d %b %H:%M:%S} IST"


def schedule_manage_view(scheduler, key, row):
    state = row["state"]
    online_since = getattr(scheduler, "online_since", {}).get(key)
    started_at = getattr(scheduler, "started_at", {}).get(key)
    status = schedule_status(scheduler, key, row)
    duration = (f'Duration: {row["duration"] // 60} min' if row["duration"] else
                f'Stop: {datetime.fromtimestamp(row["expires"], INDIA_TIMEZONE):%d %b %H:%M} IST')
    text = (f'Creator: {schedule_creator_label(row.get("url", ""))} · {schedule_expiry_label(row)}\n'
            f'Status: {status}\nDelay: {row["delay"] // 60} min | Quality: {row["quality"]}\n'
            f'{duration}\nID: {key}')
    text += "\n" + schedule_check_text(scheduler, key)
    progress = schedule_progress_text(row, " | ")
    if progress:
        text += "\n" + progress
    def button(label, action):
        return InlineKeyboardButton(label, callback_data=f"sm:{key}:{action}")
    if state == "waiting":
        buttons = [[button("✏️ Update", "edit"), button("❌ Cancel", "cancel")]]
        if online_since is not None:
            buttons.append([button("▶️ Start now", "now")])
    else:
        buttons = [[button("⏹ Stop & Upload", "cancel")]]
        if started_at is not None and row["duration"] is not None:
            buttons[0].insert(0, button("✏️ Update duration", "duration"))
    if row["duration"] is not None:
        buttons.append([button("Extend by 7 days", "extend")])
    buttons.append([button("🔄 Refresh", "refresh"), InlineKeyboardButton("⬅️ All schedules", callback_data="sm:list:home")])
    return text, InlineKeyboardMarkup(buttons)


def schedule_list_view(scheduler, owner, page=0):
    rows = [(key, row) for key, row in scheduler.rows.items() if row["owner"] == owner]
    page_size = 5
    last_page = max(0, (len(rows) - 1) // page_size)
    page = max(0, min(page, last_page))
    lines = [f"📋 My Schedules ({len(rows)}/20) · Page {page + 1}/{last_page + 1}", ""]
    buttons = []
    for index, (key, row) in enumerate(rows[page * page_size:(page + 1) * page_size], page * page_size + 1):
        label = schedule_creator_label(row.get("url", ""))
        status = schedule_status(scheduler, key, row)
        duration = f'{row["duration"] // 60} min' if row["duration"] else "fixed stop"
        lines.append(f'{index}. {label} · {schedule_expiry_label(row)}\n{status} · Delay {row["delay"] // 60} min · Duration: {duration} · {row["quality"]}')
        lines.append(schedule_check_text(scheduler, key))
        progress = schedule_progress_text(row)
        if progress:
            lines.append(progress)
        lines.append("")
        actions = [InlineKeyboardButton(f"{index}. {label[:48]}", callback_data=f"sm:{key}:refresh")]
        if row["duration"] is not None:
            actions.append(InlineKeyboardButton("Extend by 7 days", callback_data=f"sm:{key}:extend"))
        buttons.append(actions)
    if not rows:
        lines.append("No active recording schedules.")
    else:
        lines.append("\nTap Refresh for the latest countdown/status, or tap a creator to manage.")
    navigation = []
    if page > 0:
        navigation.append(InlineKeyboardButton("⬅️ Previous", callback_data=f"sm:list:p{page - 1}"))
    if page < last_page:
        navigation.append(InlineKeyboardButton("Next ➡️", callback_data=f"sm:list:p{page + 1}"))
    if navigation:
        buttons.append(navigation)
    buttons.append([InlineKeyboardButton("🔄 Refresh", callback_data=f"sm:list:p{page}"),
                    InlineKeyboardButton("➕ New schedule", callback_data="menu:schedule")])
    buttons.append([InlineKeyboardButton("⬅️ Main menu", callback_data="menu:back")])
    return "\n".join(lines), InlineKeyboardMarkup(buttons)


def recording_history_view(owner, page=0):
    page = max(0, min(page, 10000))
    size = 10
    rows = live_job_store.get_history_for_owner(owner, size + 1, page * size)
    lines = [f"📜 Recording History · Page {page + 1}", ""]
    states = {"recording": "🔴 Recording", "finalizing": "⚙️ Finalizing",
              "uploading": "📤 Uploading", "completed": "✅ Uploaded",
              "failed": "❌ Failed — recovery may be available", "expired": "⌛ Expired"}
    for row in rows[:size]:
        creator = schedule_creator_label(row["source_url"])
        if creator == "Unknown creator":
            creator = " ".join(str(row["title"]).split())[:100] or "Recording"
        stamp = datetime.fromtimestamp(row["created_at"], INDIA_TIMEZONE)
        duration = row["duration_seconds"]
        media_bytes = row["media_bytes"]
        duration_label = f"{duration / 60:.1f} min" if duration is not None else "Unknown duration"
        size_label = f"{media_bytes / 1048576:.1f} MiB" if media_bytes is not None else "Unknown size"
        attempts = row["upload_attempts"]
        if row["state"] == "upload_pending":
            state = "⏳ Retry queued" if attempts else "⏳ Upload pending"
            if attempts >= MAX_LIVE_UPLOAD_ATTEMPTS:
                state = "⚠️ Retry limit reached; awaiting final status"
        else:
            state = states.get(row["state"], "Unknown")
        lines.extend([f"{creator} · {stamp:%d %b %Y %H:%M} IST",
                      f"{duration_label} · {size_label} · {row['quality']}",
                      f"{state} · Upload attempts: {attempts}/{MAX_LIVE_UPLOAD_ATTEMPTS}", ""])
    if not rows:
        lines.append("No recordings on this page.")
    lines.append("Pending uploads are checked for retry every 5 minutes. Older entries may lack media metadata.")
    buttons = []
    navigation = []
    if page > 0:
        navigation.append(InlineKeyboardButton("⬅️ Previous", callback_data=f"rh:{page - 1}"))
    if len(rows) > size:
        navigation.append(InlineKeyboardButton("Next ➡️", callback_data=f"rh:{page + 1}"))
    if navigation:
        buttons.append(navigation)
    buttons.append([InlineKeyboardButton("🔄 Refresh", callback_data=f"rh:{page}"),
                    InlineKeyboardButton("📂 Recover", callback_data="menu:recover")])
    buttons.append([InlineKeyboardButton("⬅️ Main menu", callback_data="menu:back")])
    return "\n".join(lines), InlineKeyboardMarkup(buttons)


async def show_recording_history(query, page):
    text, keyboard = recording_history_view(query.from_user.id, page)
    try:
        await query.edit_message_text(text, reply_markup=keyboard)
    except TelegramError as exc:
        if "not modified" not in str(exc).lower():
            raise


async def recording_history_command(update, context):
    if not update.message:
        return
    if update.message.chat.type != "private" or not is_telegram_user_allowed(update.effective_user.id, settings.allowed_telegram_user_ids):
        await update.message.reply_text("Authorized private chats only.")
        return
    text, keyboard = recording_history_view(update.effective_user.id)
    await update.message.reply_text(text, reply_markup=keyboard)


async def recording_history_callback(update, context):
    query = update.callback_query
    if not query or not query.message:
        return
    if query.message.chat.type != "private" or not is_telegram_user_allowed(query.from_user.id, settings.allowed_telegram_user_ids):
        await query.answer("Authorized private chats only.", show_alert=True)
        return
    page = (query.data or "").removeprefix("rh:")
    if not page.isdigit() or len(page) > 5:
        await query.answer("Invalid page.", show_alert=True)
        return
    await query.answer()
    await show_recording_history(query, int(page))


async def send_due_schedule_reminders(application):
    scheduler = application.bot_data.get("recording_scheduler")
    if scheduler is None:
        return
    for key, row in list(scheduler.rows.items()):
        expires = row["expires"]
        if row["duration"] is None or not 0 < expires - time.time() <= 86400:
            continue
        if not is_telegram_user_allowed(row["owner"], settings.allowed_telegram_user_ids):
            continue
        if scheduler.rows.get(key) is not row or live_job_store.expiry_reminder_sent(key, expires):
            continue
        keyboard = InlineKeyboardMarkup([[
            InlineKeyboardButton("Extend by 7 days", callback_data=f"sm:{key}:extend"),
            InlineKeyboardButton("View schedule", callback_data=f"sm:{key}:refresh"),
        ]])
        try:
            await application.bot.send_message(
                chat_id=row["chat"],
                text=f"⏰ Schedule expiry reminder\n{schedule_creator_label(row['url'])}\n{schedule_expiry_label(row)}\nExtend before expiry to keep your saved recording progress.",
                reply_markup=keyboard, read_timeout=15, write_timeout=15,
            )
        except TelegramError:
            logger.warning("Could not send schedule expiry reminder; will retry.")
            continue
        live_job_store.mark_expiry_reminded(key, expires)


async def schedule_expiry_reminders(application):
    while True:
        lease = deploy_guard.acquire()
        if lease is not None:
            try:
                await send_due_schedule_reminders(application)
            except Exception:
                logger.exception("Could not check schedule expiry reminders")
            finally:
                deploy_guard.release(lease)
        await asyncio.sleep(60)


def schedule_cancel_view(scheduler, owner):
    rows = [(key, row) for key, row in scheduler.rows.items() if row["owner"] == owner]
    lines = ["❌ Cancel a schedule", ""]
    buttons = []
    for index, (key, row) in enumerate(rows, 1):
        label = schedule_creator_label(row.get("url", ""))
        lines.append(f"{index}. {label}\n{schedule_status(scheduler, key, row)}\n{schedule_check_text(scheduler, key)}")
        buttons.append([InlineKeyboardButton(f"{index}. {label[:48]}", callback_data=f"sm:{key}:cancelpick")])
    lines.append("\nSelect a schedule to cancel." if rows else "No active recording schedules.")
    buttons.append([InlineKeyboardButton("🔄 Refresh", callback_data="sm:list:cancel"),
                    InlineKeyboardButton("⬅️ All schedules", callback_data="sm:list:home")])
    return "\n".join(lines), InlineKeyboardMarkup(buttons)


async def schedules_command(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    scheduler = await _get_scheduler(update, context)
    if scheduler is None:
        return
    text, keyboard = schedule_list_view(scheduler, update.effective_user.id)
    await update.message.reply_text(text, reply_markup=keyboard)


async def schedule_manage_callback(update, context):
    query = update.callback_query
    if not query or not query.message or not query.data:
        return
    owner = query.from_user.id
    if not is_telegram_user_allowed(owner, settings.allowed_telegram_user_ids) or query.message.chat.type != "private":
        await query.answer("Authorized private chats only.", show_alert=True)
        return
    parts = query.data.split(":")
    if len(parts) != 3:
        await query.answer("Invalid action.", show_alert=True)
        return
    _, key, action = parts
    scheduler = context.application.bot_data.get("recording_scheduler")
    if key == "list" and scheduler is not None and (action in {"home", "cancel"} or (action.startswith("p") and action[1:].isdigit() and len(action) <= 4)):
        await query.answer()
        if action == "cancel":
            text, keyboard = schedule_cancel_view(scheduler, owner)
        else:
            text, keyboard = schedule_list_view(scheduler, owner, int(action[1:]) if action.startswith("p") else 0)
        try:
            await query.edit_message_text(text, reply_markup=keyboard)
        except TelegramError as exc:
            if "not modified" not in str(exc).lower():
                raise
        return
    row = scheduler.rows.get(key) if scheduler else None
    if row is None or row["owner"] != owner:
        await query.answer("Schedule no longer active.", show_alert=True)
        return
    def button(label, act):
        return InlineKeyboardButton(label, callback_data=f"sm:{key}:{act}")
    if action == "refresh":
        await query.answer()
        text, keyboard = schedule_manage_view(scheduler, key, row)
        try:
            await query.edit_message_text(text, reply_markup=keyboard)
        except TelegramError as exc:
            if "not modified" not in str(exc).lower():
                raise
        return
    if action == "extend":
        try:
            scheduler.extend_expiry(owner, key)
        except ValueError as exc:
            await query.answer(str(exc), show_alert=True)
            return
        except OSError:
            logger.exception("Could not persist schedule expiry")
            await query.answer("Could not save extension. Try again.", show_alert=True)
            return
        await query.answer("Schedule extended by 7 days.")
        text, keyboard = schedule_manage_view(scheduler, key, row)
        await query.edit_message_text(text, reply_markup=keyboard)
        return
    if action == "edit":
        if row["state"] != "waiting":
            await query.answer("Only duration can change during a recording.", show_alert=True)
            return
        buttons = [[button("Change start delay", "delay")], [button("Change quality", "quality")]]
        if row["duration"] is not None:
            buttons.insert(1, [button("Change duration", "duration")])
        buttons.append([button("Back", "refresh")])
        await query.answer()
        await query.edit_message_text("Update schedule: " + schedule_creator_label(row["url"]),
                                      reply_markup=InlineKeyboardMarkup(buttons))
        return
    if action in {"delay", "duration", "quality"}:
        if row["state"] == "recording" and (action != "duration" or key not in scheduler.started_at):
            await query.answer("Setting cannot be changed now.", show_alert=True)
            return
        if action == "duration" and row["duration"] is None:
            await query.answer("Fixed stop-time schedule.", show_alert=True)
            return
        prompts = {"delay": "Enter start delay (0–720 minutes).",
                   "duration": "Enter total recording duration (1–720 minutes, measured from recording start).",
                   "quality": "Enter quality: 480p, 720p, 1080p or original."}
        drafts = _schedule_drafts(context)
        draft_key = (owner, query.message.chat.id)
        old = drafts.get(draft_key)
        if old and old["stage"] == "busy":
            await query.answer("Schedule form is processing.", show_alert=True)
            return
        draft = {"schedule_id": key, "stage": "busy", "touched": time.monotonic(),
                 "prompt_message": old.get("prompt_message") if old else None}
        drafts[draft_key] = draft
        await query.answer()
        await _schedule_prompt(query.message, draft, "edit_" + action, prompts[action])
        return
    if action in {"cancel", "cancelpick"}:
        await query.answer()
        creator = schedule_creator_label(row.get("url", ""))
        label = "Stop recording and upload usable media?" if row["state"] == "recording" else "Cancel this schedule?"
        back = (InlineKeyboardButton("No", callback_data="sm:list:cancel")
                if action == "cancelpick" else button("No", "refresh"))
        await query.edit_message_text(f"{creator}\n{label}", reply_markup=InlineKeyboardMarkup([
            [button("Yes", "confirmcancel"), back]]))
        return
    if action == "confirmcancel":
        await query.answer()
        was_recording = row["state"] == "recording"
        creator = schedule_creator_label(row.get("url", ""))
        removed = await scheduler.cancel(owner, key)
        result = ("Stopping; normal finalization and upload follows." if was_recording else "Schedule cancelled.") if removed else "Schedule no longer active."
        await query.edit_message_text(f"{creator}\n{result}", reply_markup=InlineKeyboardMarkup([
            [InlineKeyboardButton("Cancel another", callback_data="sm:list:cancel"),
             InlineKeyboardButton("⬅️ All schedules", callback_data="sm:list:home")]]))
        return
    if action == "now":
        try:
            scheduler.start_now(owner, key)
        except ValueError as exc:
            await query.answer(str(exc), show_alert=True)
            return
        await query.answer("Start requested; rechecking availability.")
        text, keyboard = schedule_manage_view(scheduler, key, row)
        await query.edit_message_text(text, reply_markup=keyboard)
        return
    await query.answer("Unknown action.", show_alert=True)


async def unschedule_command(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    scheduler = await _get_scheduler(update, context)
    if scheduler is None:
        return
    owner = update.effective_user.id
    if not context.args:
        text, keyboard = schedule_cancel_view(scheduler, owner)
        await update.message.reply_text(text, reply_markup=keyboard)
        await _delete_schedule_form_message(update.message)
        return
    if len(context.args) != 1:
        await update.message.reply_text("Use /unschedule to select a schedule, or /unschedule ID.")
        return
    row = scheduler.rows.get(context.args[0])
    creator = schedule_creator_label(row.get("url", "")) if row and row["owner"] == owner else None
    removed = await scheduler.cancel(owner, context.args[0])
    await update.message.reply_text(f"{creator}: schedule cancelled." if removed and creator else "Schedule not found.")
    await _delete_schedule_form_message(update.message)


async def ask_live_quality(update: Update, url: str) -> None:
    if not update.message:
        return
    user_id = update.effective_user.id if update.effective_user else 0
    now = time.monotonic()
    # Bound stale one-time callback tokens so abandoned quality prompts do not
    # accumulate for the lifetime of the bot.
    expired = [key for key, value in pending_live.items() if now - value[2] > 900]
    for key in expired:
        pending_live.pop(key, None)

    request_id = uuid.uuid4().hex
    pending_live[request_id] = (url, user_id, now)
    keyboard = InlineKeyboardMarkup([
        [
            InlineKeyboardButton("480p", callback_data=f"quality:{request_id}:480p"),
            InlineKeyboardButton("720p", callback_data=f"quality:{request_id}:720p"),
        ],
        [
            InlineKeyboardButton("1080p", callback_data=f"quality:{request_id}:1080p"),
            InlineKeyboardButton("Source size", callback_data=f"quality:{request_id}:original"),
        ],
    ])
    await update.message.reply_text(
        "🎥 <b>Choose recording output resolution:</b>",
        reply_markup=keyboard,
        parse_mode=ParseMode.HTML,
    )


async def process_live_url(update: Update, url: str, quality: str) -> LiveJob | None:
    if not update.message:
        return
    user_id = update.effective_user.id if update.effective_user else 0

    # Each recording has its own job ID; the global semaphore limits concurrent jobs.
    try:
        await asyncio.wait_for(live_semaphore.acquire(), timeout=0.1)
    except asyncio.TimeoutError:
        await update.message.reply_text("⚠️ The live-recording capacity is currently full. Try again later.")
        return

    try:
        require_minimum_free_space(settings.temp_root, settings.min_free_disk_mb)
    except StorageGuardError as exc:
        live_semaphore.release()
        logger.warning("Rejecting new live recording because storage is unavailable: %s", exc)
        await update.message.reply_text(f"⚠️ {html.escape(str(exc))}")
        return

    try:
        job = await downloader.start_live_recording(url, quality)
        # The recorder has been spawned; exclude stream-resolution time from the elapsed duration.
        recording_started_at = datetime.now(INDIA_TIMEZONE)
        recording_started_monotonic = time.monotonic()
    except BaseException as exc:
        live_semaphore.release()
        if isinstance(exc, asyncio.CancelledError):
            raise
        await update.message.reply_text(
            f"❌ Couldn’t start live recording: {html.escape(str(exc)[:700])}",
            parse_mode=ParseMode.HTML,
        )
        return

    try:
        live_job_store.create_job(
            job_id=job.job_id,
            chat_id=update.message.chat.id,
            user_id=user_id,
            source_url=job.source_url,
            title=job.title,
            quality=job.quality,
            output_dir=job.output_dir,
            log_path=job.log_path,
        )
    except Exception as exc:
        logger.exception("Could not persist live job %s", job.job_id)
        try:
            await downloader.stop_live_recording(job)
        finally:
            # Never delete media merely because the state database is unavailable.
            live_semaphore.release()
        await update.message.reply_text(
            "Recording stopped because durable job tracking could not be saved. "
            "Any partial recording has been retained on the server."
        )
        return

    try:
        status = await update.message.reply_text(
            live_recording_status_text(
                job, recording_started_at, recording_started_monotonic
            ),
            reply_markup=live_recording_keyboard(job.job_id),
            parse_mode=ParseMode.HTML,
        )
    except BaseException as exc:
        try:
            await downloader.stop_live_recording(job)
        finally:
            try:
                live_job_store.set_state(job.job_id, "finalizing", error=str(exc)[:2000])
            finally:
                live_semaphore.release()
        # Keep the job row and output directory for startup recovery.
        raise

    active_live_jobs[job.job_id] = (job, user_id)
    live_status_messages[job.job_id] = status
    live_tasks[job.job_id] = asyncio.create_task(
        finish_live_job(
            job, update, status, recording_started_at, recording_started_monotonic
        )
    )
    return job


async def process_url(update: Update, url: str) -> None:
    if not update.message:
        return
    if downloader.is_live_url(url):
        await ask_live_quality(update, url)
        return

    status = await update.message.reply_text("⏳ Processing your media...")
    result: DownloadResult | None = None
    profile_results: list[DownloadResult] = []
    output_dir: Path | None = None
    progress_stop: asyncio.Event | None = None
    progress_task: asyncio.Task | None = None
    progress_file: Path | None = None
    delivered_paths: set[Path] = set()
    stop_reported = False
    retain_on_failure = False

    try:
        async with semaphore:
            try:
                require_minimum_free_space(settings.temp_root, settings.min_free_disk_mb)
            except StorageGuardError as exc:
                logger.warning("Rejecting new download because storage is unavailable: %s", exc)
                try:
                    await status.edit_text(f"⚠️ {html.escape(str(exc))}")
                except TelegramError:
                    logger.warning("Could not report low storage to Telegram", exc_info=True)
                return

            try:
                await update.message.chat.send_action(ChatAction.UPLOAD_DOCUMENT)
                output_dir = Path(tempfile.mkdtemp(prefix="utd-host-", dir=settings.temp_root))
                progress_file = Path(settings.temp_root) / f".download-progress-{uuid.uuid4().hex}.json"
                progress_stop = asyncio.Event()
                progress_task = asyncio.create_task(
                    watch_download_progress(progress_file, status, progress_stop, output_dir),
                    name=f"download-progress-{uuid.uuid4().hex[:8]}",
                )
                host = (urlparse(url).hostname or "").lower()
                # One proxy per job, only when the target host matches
                # DOWNLOAD_PROXY_DOMAINS; "" means direct.
                job_proxy_url = proxy_url_for_target(
                    url,
                    settings.download_proxy_urls,
                    proxy_domain_store.domains,
                )

                async with asyncio.timeout(settings.download_timeout_seconds):
                    if is_x_profile_url(url):
                        profile_dir = output_dir
                        await status.edit_text(
                            "🐦 <b>Reading X profile media timeline and downloading videos...</b>",
                            parse_mode=ParseMode.HTML,
                        )
                        archive_paths, video_count, skipped_count = await download_x_profile_video_archives(
                            url,
                            profile_dir,
                            max_file_size_bytes=settings.max_file_size_mb * 1024 * 1024,
                            timeout_seconds=settings.download_timeout_seconds,
                            minimum_free_disk_mb=settings.min_free_disk_mb,
                            cookies_file=settings.x_cookies_file or None,
                            proxy_url=job_proxy_url,
                        )
                        total_parts = len(archive_paths)
                        for part_number, archive_path in enumerate(archive_paths, start=1):
                            profile_result = DownloadResult(
                                archive_path,
                                f"X profile videos — Part {part_number}/{total_parts} "
                                f"({video_count} video(s) total)",
                                "gallery-dl ZIP archive",
                                url,
                            )
                            profile_results.append(profile_result)
                            await status.edit_text(
                                f"📤 <b>Uploading X profile videos</b>\n\n"
                                f"Archive: {part_number}/{total_parts}\n"
                                f"Videos archived: {video_count}\n"
                                f"Skipped for upload-size limit: {skipped_count}",
                                parse_mode=ParseMode.HTML,
                            )
                            await send_result(
                                update, profile_result, status, keep_status=True
                            )
                            delivered_paths.add(archive_path.resolve())
                        await status.edit_text(
                            f"✅ <b>X profile download complete</b>\n\n"
                            f"Videos archived: {video_count}\n"
                            f"Archive parts sent: {total_parts}\n"
                            f"Skipped over-size videos: {skipped_count}",
                            parse_mode=ParseMode.HTML,
                        )
                        # Leave the completed progress message visible.
                    elif is_x_status_url(url):
                        x_media, x_title = await download_x_status_media(
                            url,
                            output_dir,
                            max_file_size_bytes=settings.max_file_size_mb * 1024 * 1024,
                            timeout_seconds=settings.download_timeout_seconds,
                            minimum_free_disk_mb=settings.min_free_disk_mb,
                            cookies_file=settings.x_cookies_file or None,
                            proxy_url=job_proxy_url,
                        )
                        result = DownloadResult(
                            x_media[0],
                            x_title,
                            "gallery-dl",
                            url,
                            x_media[1:],
                        )
                    elif is_turbo_url(url):
                        special_path, title, engine = await download_turbo(
                            url,
                            output_dir,
                            settings.max_file_size_mb * 1024 * 1024,
                            settings.default_user_agent or downloader.user_agent,
                            progress_file=progress_file,
                            proxy_url=job_proxy_url,
                        )
                        result = DownloadResult(special_path, title, engine, url)
                    elif host == "gofile.io" or host.endswith(".gofile.io"):
                        special_path, title, engine = await download_gofile_robust(
                            url,
                            output_dir,
                            settings.max_file_size_mb * 1024 * 1024,
                            settings.default_user_agent or downloader.user_agent,
                            proxy_url=job_proxy_url,
                        )
                        result = DownloadResult(special_path, title, engine, url)
                    else:
                        special = await download_special_host(
                            url,
                            output_dir,
                            settings.max_file_size_mb * 1024 * 1024,
                            settings.default_user_agent or downloader.user_agent,
                            proxy_url=job_proxy_url,
                        )
                        if special is not None:
                            special_path, title, engine = special
                            result = DownloadResult(special_path, title, engine, url)
                        else:
                            result = await downloader.download(
                                url, progress_file=progress_file,
                                output_dir=output_dir, proxy_url=job_proxy_url,
                            )

                if progress_stop is not None:
                    progress_stop.set()
                    if progress_task is not None:
                        await progress_task
                # Profile jobs send one or more ZIP archives above. Standard jobs
                # still use the existing single-result delivery path.
                if not profile_results:
                    # Upload time is intentionally not counted against the download timeout.
                    await status.edit_text(
                        format_transfer_stage(
                            "processing", int(result.path.stat().st_size) if result else 0
                        ),
                        parse_mode=ParseMode.HTML,
                    )
                    await send_result(
                        update, result, status, delivered_paths=delivered_paths,
                    )
            except asyncio.CancelledError:
                if progress_stop is not None:
                    progress_stop.set()
                if progress_task is not None and not progress_task.done():
                    await progress_task
                current = asyncio.current_task()
                if current in stop_partial_delivery_tasks and output_dir is not None:
                    partial_delivery_in_progress.add(current)
                    try:
                        uploads, skipped = await asyncio.to_thread(
                            prepare_partial_uploads,
                            output_dir,
                            settings.max_file_size_mb * 1024 * 1024,
                            delivered_paths,
                            settings.min_free_disk_mb,
                        )
                        if uploads:
                            await status.edit_text(
                                f"📦 Download stopped. Sending completed files ({len(uploads)} upload(s))..."
                            )
                            recovered = 0
                            for file_path, item_count in uploads:
                                partial_result = DownloadResult(
                                    file_path, f"Recovered {item_count} completed file(s)",
                                    "Stopped download", url,
                                )
                                await send_result(
                                    update, partial_result, status,
                                    delivered_paths=delivered_paths, keep_status=True,
                                )
                                recovered += item_count
                            await status.edit_text(
                                f"⏹ Download stopped. ✅ Sent {recovered} completed file(s) to Telegram."
                                + (f" Skipped {skipped} incomplete/invalid/oversized item(s)." if skipped else "")
                            )
                            stop_reported = True
                        elif skipped:
                            await status.edit_text(
                                f"⏹ Download stopped. No safely completed files to send; skipped {skipped} invalid/oversized file(s)."
                            )
                            stop_reported = True
                    except Exception:
                        retain_on_failure = True
                        stop_reported = True
                        logger.exception("Could not send completed files after /stop for %s", url)
                        try:
                            await status.edit_text(
                                "⚠️ Download stopped, but completed-file upload failed. "
                                "Recovery files were retained on the server."
                            )
                        except TelegramError:
                            logger.warning("Could not report stopped-download recovery failure", exc_info=True)
                    finally:
                        partial_delivery_in_progress.discard(current)
                raise
            except Exception as exc:
                logger.exception("Download/delivery failed for %s", url)
                source_host = (urlparse(url).hostname or "").lower().rstrip(".")
                error_text = str(exc)
                error_lower = error_text.lower()
                is_x_host = (
                    source_host == "x.com" or source_host.endswith(".x.com")
                    or source_host == "twitter.com" or source_host.endswith(".twitter.com")
                )
                x_access_markers = (
                    "age-restricted", "age restricted", "age verification",
                    "login required", "sign in to confirm", "requires authentication",
                    "not authorized to view", "no video could be found in this tweet",
                )
                if source_host == "snapchat.com" or source_host.endswith(".snapchat.com"):
                    display_error = "Snapchat could not provide a downloadable video. The clip may be unavailable or access-restricted."
                elif (
                    (source_host == "threads.com" or source_host.endswith(".threads.com") or source_host == "threads.net" or source_host.endswith(".threads.net"))
                    and "geo-blocked" in error_lower
                ):
                    display_error = "Threads has blocked this post in the bot server’s region, so its media isn’t available there."
                elif is_x_host and any(marker in error_lower for marker in x_access_markers):
                    display_error = "X didn’t provide media for this post. If it is age-restricted, refresh the configured X session from an account that can view it."
                elif classify_download_network_error(exc) == "restricted":
                    display_error = "The source refused access or requires additional authorization. No access restrictions were bypassed."
                elif classify_download_network_error(exc) == "transient":
                    display_error = "The source connection was interrupted or reset. The server could not retrieve the media. Try again later if you have permission to download it."
                elif classify_download_network_error(exc) == "tls":
                    display_error = "The secure HTTPS connection to the source failed. TLS verification remains enabled."
                elif "downloaded media file is empty" in error_lower:
                    display_error = "The source returned empty media. No file was delivered."
                elif "source returned invalid json" in error_lower:
                    display_error = "The source returned an invalid response. No file was delivered."
                elif "no media file was produced" in error_lower:
                    display_error = "The extractor did not produce a media file."
                elif "file exceeds the configured size limit" in error_lower:
                    display_error = "The media exceeds the configured file-size limit."
                elif "Traceback" in error_text or "yt-dlp failed:" in error_text:
                    display_error = "The source site could not provide a downloadable media file. Check that the link is public and try again."
                else:
                    display_error = error_text
                try:
                    await status.edit_text(
                        "<b>Couldn’t download or deliver this media</b>\n\n"
                        f"<code>{html.escape(display_error[:700])}</code>",
                        parse_mode=ParseMode.HTML,
                    )
                except TelegramError:
                    logger.warning("Could not update failed download status", exc_info=True)
            finally:
                if progress_stop is not None:
                    progress_stop.set()
                if progress_task is not None and not progress_task.done():
                    progress_task.cancel()
                    try:
                        await progress_task
                    except asyncio.CancelledError:
                        pass
                if progress_file is not None:
                    progress_file.unlink(missing_ok=True)
                    progress_file.with_suffix(progress_file.suffix + ".tmp").unlink(missing_ok=True)
                if retain_on_failure:
                    logger.error("Completed media retained for manual recovery: %s", output_dir)
                elif output_dir is not None:
                    shutil.rmtree(output_dir, ignore_errors=True)
                elif result is not None:
                    shutil.rmtree(result.path.parent, ignore_errors=True)
    except asyncio.CancelledError:
        # Also handles cancellation before the download semaphore was acquired.
        if not stop_reported:
            try:
                await status.edit_text("⏹ Download stopped with /stop. No completed files to send.")
            except TelegramError:
                logger.warning("Could not update cancelled download status", exc_info=True)
        raise


async def callback_handler(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    query = update.callback_query
    if not query or not query.data:
        return
    user_id = query.from_user.id if query.from_user else None
    if not is_telegram_user_allowed(user_id, settings.allowed_telegram_user_ids):
        await query.answer("You are not authorized to use this bot.", show_alert=True)
        return
    if query.data.startswith("quality:"):
        parts = query.data.split(":", 2)
        if len(parts) != 3:
            await query.answer("Invalid quality selection.", show_alert=True)
            return
        _, request_id, quality = parts
        if quality not in {"480p", "720p", "1080p", "original"}:
            await query.answer("Invalid quality selection.", show_alert=True)
            return
        pending = pending_live.get(request_id)
        if not pending:
            await query.answer()
            await query.edit_message_text("ℹ️ This quality selection has expired. Send the live URL again.")
            return
        url, owner_id, created_at = pending
        if owner_id != query.from_user.id:
            await query.answer("Only the person who requested this recording can select its quality.", show_alert=True)
            return
        pending_live.pop(request_id, None)
        if time.monotonic() - created_at > 900:
            await query.answer()
            await query.edit_message_text("ℹ️ This quality selection has expired. Send the live URL again.")
            return

        await query.answer()

        class CallbackMessageProxy:
            def __init__(self, message):
                self._message = message

            def __getattr__(self, name):
                attribute = getattr(self._message, name)
                # Later uploads must not quote the removed quality prompt,
                # including in group chats where quoting is normally default.
                if name in {"reply_text", "reply_video", "reply_photo", "reply_document", "reply_media_group"}:
                    def reply(*args, **kwargs):
                        kwargs.setdefault("do_quote", False)
                        return attribute(*args, **kwargs)
                    return reply
                return attribute

        class CallbackUpdateProxy:
            def __init__(self, callback):
                self.message = CallbackMessageProxy(callback.message)
                self.effective_user = callback.from_user

        async def begin_live_recording() -> None:
            # Remove the buttons without creating an extra startup notification.
            # Keep the original message available for replies until startup has
            # produced its real recording status or an error.
            try:
                try:
                    await query.edit_message_reply_markup(reply_markup=None)
                except TelegramError:
                    logger.debug("Could not clear quality selection buttons", exc_info=True)
                await process_live_url(CallbackUpdateProxy(query), url, quality)
            finally:
                await _delete_transient_status(query.message)

        await run_tracked_user_task(query.from_user.id, begin_live_recording(), starting_live_tasks)
        return

    if query.data.startswith("stop:"):
        job_id = query.data.removeprefix("stop:")
        entry = active_live_jobs.get(job_id)
        if not entry:
            await query.answer()
            await query.edit_message_text("ℹ️ This recording is already stopped or finished.")
            return
        job, owner_id = entry
        if query.from_user.id != owner_id:
            await query.answer("Only the user who started this recording can stop it.", show_alert=True)
            return
        await query.answer()
        # Stop status refreshes before replacing the live timer with the stopping message.
        job.stop_requested = True
        await query.edit_message_text(
            format_transfer_stage(
                "stopping", _live_recorded_bytes(job), frame=0
            ),
            parse_mode=ParseMode.HTML,
        )
        await downloader.stop_live_recording(job)


async def run_tracked_user_task(
    user_id: int, operation, registry: dict[int, set[asyncio.Task]]
) -> None:
    """Track one user's operation independently of Telegram's update-processing task."""
    task = asyncio.create_task(operation)
    tasks = registry.setdefault(user_id, set())
    tasks.add(task)
    try:
        await task
    except asyncio.CancelledError:
        if task.cancelled():
            # /stop cancelled only the operation; keep processing future updates.
            return
        # The Telegram update worker itself is shutting down.
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)
        raise
    finally:
        stop_partial_delivery_tasks.discard(task)
        partial_delivery_in_progress.discard(task)
        tasks.discard(task)
        if not tasks:
            registry.pop(user_id, None)


async def stop_command(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    if not update.message:
        return
    user_id = update.effective_user.id if update.effective_user else None
    if not is_telegram_user_allowed(user_id, settings.allowed_telegram_user_ids):
        await update.message.reply_text("⛔ You are not authorized to use this bot.")
        return

    if context is not None and getattr(context, "application", None) and getattr(update.message, "chat", None):
        draft = _schedule_drafts(context).pop((user_id, update.message.chat.id), None)
        if draft:
            await _delete_schedule_form_message(draft.get("prompt_message"))
    scheduler = context.application.bot_data.get("recording_scheduler") if context is not None else None
    cancelled_schedules = await scheduler.cancel_owner(user_id) if scheduler is not None else 0
    downloads = [
        task for task in active_download_tasks.get(user_id, ())
        if not task.done() and task not in partial_delivery_in_progress
    ]
    delivering = any(
        not task.done() and task in partial_delivery_in_progress
        for task in active_download_tasks.get(user_id, ())
    )
    starting = [task for task in starting_live_tasks.get(user_id, ()) if not task.done()]
    live_jobs = [
        job for job, owner in list(active_live_jobs.values())
        if owner == user_id and job.process is not None and job.process.returncode is None
    ]
    pending_requests = [key for key, value in pending_live.items() if value[1] == user_id]
    for key in pending_requests:
        pending_live.pop(key, None)

    if not (downloads or starting or live_jobs or pending_requests):
        already_finalizing = any(owner == user_id for _, owner in active_live_jobs.values())
        await update.message.reply_text(
            "📦 Your completed downloads are already being sent to Telegram."
            if delivering else
            "ℹ️ Your recording has already stopped and is being finalized or uploaded."
            if already_finalizing else f"Cancelled {cancelled_schedules} recording schedule(s)."
            if cancelled_schedules else "ℹ️ No active downloads or recordings to stop."
        )
        return

    # Cancel immediately, before network I/O to Telegram, to avoid extra downloads.
    stop_partial_delivery_tasks.update(downloads)
    for task in (*downloads, *starting):
        task.cancel()
    for job in live_jobs:
        job.stop_requested = True

    # Keep the original live status informative when /stop is sent as a command.
    for job in live_jobs:
        message = live_status_messages.get(job.job_id)
        if message is not None:
            try:
                await message.edit_text(
                    format_transfer_stage("stopping", _live_recorded_bytes(job)),
                    parse_mode=ParseMode.HTML,
                )
            except TelegramError:
                logger.debug("Could not update stopped live progress", exc_info=True)

    status = await update.message.reply_text("⏹ Stopping your active operations...")
    live_results = await asyncio.gather(
        *(downloader.stop_live_recording(job) for job in live_jobs),
        return_exceptions=True,
    )
    await asyncio.gather(*downloads, *starting, return_exceptions=True)
    stop_partial_delivery_tasks.difference_update(downloads)

    summary = []
    if downloads:
        summary.append(f"⏹ Stopped {len(downloads)} download(s). Any completed files were handled in their download messages.")
    if starting:
        summary.append(f"✅ Cancelled {len(starting)} recording startup(s).")
    if live_jobs:
        summary.append(
            f"⏹ Stopped {len(live_jobs)} live recording(s). "
            "Finalizing now; valid clips will upload to Telegram."
        )
    if pending_requests:
        summary.append(f"✅ Cleared {len(pending_requests)} pending quality selection(s).")
    if any(isinstance(result, BaseException) for result in live_results):
        summary.append("⚠️ One or more recorders could not be stopped. Check recording status.")
    try:
        await status.edit_text("\n".join(summary))
    except TelegramError:
        logger.warning("Could not update /stop confirmation", exc_info=True)


async def handle_message(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    if not update.message or not update.message.text:
        return

    user = update.effective_user
    user_id = user.id if user else None
    if not is_telegram_user_allowed(user_id, settings.allowed_telegram_user_ids):
        await update.message.reply_text("⛔ You are not authorized to use this bot.")
        return

    if await handle_proxy_add_reply(update, context):
        return

    if await handle_schedule_draft_text(update, context):
        return

    match = URL_RE.search(update.message.text.strip())
    if not match:
        await update.message.reply_text("🔗 Please send a valid HTTP or HTTPS link.")
        return

    url = match.group(0).rstrip(".,!?;:)]}")

    async def validate_and_download() -> None:
        try:
            await validate_public_http_url(url)
        except UnsafeURL as exc:
            await update.message.reply_text(f"⛔ URL blocked: {html.escape(str(exc))}")
            return
        await process_url(update, url)

    try:
        host = urlparse(url).hostname or "Media"
        is_live = downloader.is_live_url(url)
    except ValueError:
        await update.message.reply_text("Invalid URL.")
        return
    if is_live:
        await run_tracked_user_task(user_id, validate_and_download(), active_download_tasks)
        return

    # Hold a lease for the entire queued/active lifetime, not just the update handler.
    lease = deploy_guard.acquire()
    if lease is None:
        await update.message.reply_text("Bot is restarting. Please resend your URL shortly.")
        return
    registry = active_download_tasks.setdefault(user_id, set())

    def done(task):
        registry.discard(task)
        if not registry and active_download_tasks.get(user_id) is registry:
            active_download_tasks.pop(user_id, None)
        stop_partial_delivery_tasks.discard(task)
        partial_delivery_in_progress.discard(task)
        deploy_guard.release(lease)
        if not task.cancelled() and task.exception() is not None:
            logger.error("Queued download task failed (%s)", type(task.exception()).__name__)

    try:
        entry = download_queue.submit(user_id, host[:60], validate_and_download, done)
    except BaseException as exc:
        deploy_guard.release(lease)
        if not registry:
            active_download_tasks.pop(user_id, None)
        if isinstance(exc, ValueError):
            await update.message.reply_text(str(exc))
            return
        raise
    registry.add(entry.task)
    position = download_queue.position(entry)
    if position is not None:
        await update.message.reply_text(
            f"📥 Added to queue · Position #{position} · {host}\nTask: {entry.key}",
            reply_markup=InlineKeyboardMarkup([
                [InlineKeyboardButton("📥 View queue", callback_data="menu:queue")],
                [InlineKeyboardButton("❌ Cancel", callback_data=f"dq:{entry.key}:cancel:0")],
            ]),
        )


def download_queue_view(owner, page):
    rows = [(entry, "Active") for entry in download_queue.active.values() if entry.owner == owner]
    rows += [(entry, f"Waiting #{index}") for index, entry in enumerate(download_queue.waiting, 1) if entry.owner == owner]
    page = max(0, min(page, max(0, (len(rows) - 1) // 8)))
    active = sum(state == "Active" for _, state in rows)
    lines = [f"📥 Your Download Queue", f"Active: {active} · Waiting: {len(rows) - active}", ""]
    buttons = []
    for index, (entry, state) in enumerate(rows[page * 8:page * 8 + 8], page * 8 + 1):
        lines.append(f"{index}. {entry.label} · {state}\nID: {entry.key}")
        if state != "Active":
            buttons.append([
                InlineKeyboardButton(f"⬆️ {index} Priority", callback_data=f"dq:{entry.key}:priority:{page}"),
                InlineKeyboardButton(f"❌ {index} Cancel", callback_data=f"dq:{entry.key}:cancel:{page}"),
            ])
    if not rows:
        lines.append("Queue is empty. Send a media URL to download.")
    nav = []
    if page:
        nav.append(InlineKeyboardButton("⬅️ Previous", callback_data=f"dq:list:show:{page-1}"))
    if (page + 1) * 8 < len(rows):
        nav.append(InlineKeyboardButton("Next ➡️", callback_data=f"dq:list:show:{page+1}"))
    if nav:
        buttons.append(nav)
    buttons.append([InlineKeyboardButton("🔄 Refresh", callback_data=f"dq:list:show:{page}"),
                    InlineKeyboardButton("⬅️ Main Menu", callback_data="menu:back")])
    return "\n".join(lines), InlineKeyboardMarkup(buttons)


async def download_queue_callback(update, context):
    query = update.callback_query
    if not query or not query.message or not query.data:
        return
    owner = query.from_user.id
    if not is_telegram_user_allowed(owner, settings.allowed_telegram_user_ids) or query.message.chat.type != "private":
        await query.answer("Authorized private chats only.", show_alert=True)
        return
    try:
        _, key, action, page_text = query.data.split(":")
        page = int(page_text)
    except ValueError:
        await query.answer("Invalid action.", show_alert=True)
        return
    if action == "show" and key == "list":
        await query.answer()
    elif action in {"cancel", "priority"}:
        changed = download_queue.change(owner, key, action)
        await query.answer(("Cancelled." if action == "cancel" else "Moved to front.") if changed else "Task is no longer waiting.", show_alert=not changed)
    else:
        await query.answer("Invalid action.", show_alert=True)
        return
    text, keyboard = download_queue_view(owner, page)
    try:
        await query.edit_message_text(text, reply_markup=keyboard)
    except TelegramError as exc:
        if "not modified" not in str(exc).lower():
            raise


def main() -> None:
    builder = (
        Application.builder()
        .application_class(GuardedApplication)
        .token(settings.bot_token)
        .post_init(post_init)
        .post_stop(stop_background_tasks)
        .post_shutdown(stop_background_tasks)
        # A download handler may wait for up to the configured timeout. Process
        # Stop Recording callbacks concurrently so they are not queued behind it.
        .concurrent_updates(
            max(
                4,
                settings.max_concurrent_downloads
                + settings.max_concurrent_live_recordings
                + 4,
            )
        )
        # Large media is uploaded to the Local Bot API server. The library's
        # default media write timeout is only 20 seconds, too short for some
        # large uploads. Keep API response reads and normal writes bounded too.
        .media_write_timeout(600)
        .read_timeout(120)
        .write_timeout(120)
        .connect_timeout(15)
        .pool_timeout(30)
    )
    if settings.telegram_base_url:
        builder = builder.base_url(settings.telegram_base_url)
    if settings.telegram_base_file_url:
        builder = builder.base_file_url(settings.telegram_base_file_url)
    app = builder.build()
    app.add_handler(CommandHandler("start", start))
    app.add_handler(CommandHandler("help", help_command))
    app.add_handler(CommandHandler("stop", stop_command))
    app.add_handler(CommandHandler("proxy", proxy_command))
    app.add_handler(CallbackQueryHandler(proxy_callback, pattern=r"^px:"))
    app.add_handler(CommandHandler("schedule", schedule_command))
    app.add_handler(CommandHandler("schedules", schedules_command))
    app.add_handler(CommandHandler("history", recording_history_command))
    app.add_handler(CallbackQueryHandler(recording_history_callback, pattern=r"^rh:"))
    app.add_handler(CommandHandler("unschedule", unschedule_command))
    app.add_handler(CommandHandler("cancelschedule", cancel_schedule_draft))
    app.add_handler(CallbackQueryHandler(recovery_callback, pattern=r"^rr:"))
    app.add_handler(CallbackQueryHandler(download_queue_callback, pattern=r"^dq:"))
    app.add_handler(CallbackQueryHandler(schedule_manage_callback, pattern=r"^sm:"))
    app.add_handler(CallbackQueryHandler(menu_callback_handler, pattern=r"^menu:"))
    app.add_handler(CallbackQueryHandler(callback_handler, pattern=r"^(quality:|stop:)"))
    app.add_handler(MessageHandler(filters.TEXT & ~filters.COMMAND, handle_message))
    logger.info("Universal Telegram Downloader started")
    app.run_polling(drop_pending_updates=True)


if __name__ == "__main__":
    main()
