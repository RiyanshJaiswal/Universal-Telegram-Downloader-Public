from __future__ import annotations

import os
import tempfile
from dataclasses import dataclass
from pathlib import Path

from dotenv import load_dotenv

from download_proxy import parse_download_proxy_domains, parse_download_proxy_urls

load_dotenv()


@dataclass(frozen=True)
class Settings:
    bot_token: str
    allowed_telegram_user_ids: frozenset[int]
    max_file_size_mb: int = 50
    download_timeout_seconds: int = 1800
    max_concurrent_downloads: int = 1
    max_concurrent_live_recordings: int = 10
    download_dir: str = ""
    default_user_agent: str = ""
    telegram_base_url: str = ""
    telegram_base_file_url: str = ""
    live_failed_job_retention_days: int = 30
    min_free_disk_mb: int = 512
    x_cookies_file: str = ""
    threads_cookies_file: str = ""
    # Optional per-domain HTTP proxy pool for downloads only. Both must be
    # set for proxying to happen; empty domains means everything is direct.
    download_proxy_urls: tuple[str, ...] = ()
    download_proxy_domains: tuple[str, ...] = ()

    @property
    def temp_root(self) -> str:
        return str(Path(self.download_dir).expanduser()) if self.download_dir else tempfile.gettempdir()


def _normalize_bot_api_url(value: str) -> str:
    value = value.strip().rstrip("/")
    if not value:
        return ""
    if value.endswith("/bot"):
        return value
    return f"{value}/bot"


def _normalize_file_api_url(value: str) -> str:
    value = value.strip().rstrip("/")
    if not value:
        return ""
    if value.endswith("/file/bot"):
        return value
    # TELEGRAM_BASE_URL is normally supplied as the API root or as its /bot
    # endpoint. The file endpoint is /file/bot, not /bot/file/bot.
    if value.endswith("/bot"):
        value = value[:-4]
    return f"{value}/file/bot"


def _parse_allowed_user_ids(value: str) -> frozenset[int]:
    raw = value.strip()
    if not raw:
        raise RuntimeError("ALLOWED_TELEGRAM_USER_IDS is not set. Add comma-separated Telegram user IDs to .env.")
    parts = [part.strip() for part in raw.split(",")]
    if any(not part.isdecimal() or int(part) <= 0 for part in parts):
        raise RuntimeError("ALLOWED_TELEGRAM_USER_IDS must contain positive numeric Telegram user IDs separated by commas.")
    return frozenset(int(part) for part in parts)


def is_telegram_user_allowed(user_id: int | None, allowed_user_ids: frozenset[int]) -> bool:
    """Return True only when a concrete Telegram user ID is explicitly allowed."""
    return user_id is not None and user_id in allowed_user_ids


def load_settings() -> Settings:
    token = os.getenv("BOT_TOKEN", "").strip()
    if not token:
        raise RuntimeError("BOT_TOKEN is not set. Add it to Railway Variables or .env.")

    allowed_user_ids = _parse_allowed_user_ids(os.getenv("ALLOWED_TELEGRAM_USER_IDS", ""))

    # Accept the Railway variable name already used by the deployment as well as
    # the older names. This prevents a local Bot API configuration mismatch from
    # silently falling back to the official 50 MB Bot API.
    telegram_api = os.getenv("TELEGRAM_BOT_API_URL", "") or os.getenv("TELEGRAM_BASE_URL", "")
    telegram_file_api = os.getenv("TELEGRAM_BOT_API_FILE_URL", "") or os.getenv("TELEGRAM_BASE_FILE_URL", "")

    # Telegram's hosted Bot API accepts uploads up to 50 MB. A local Bot API
    # server supports uploads up to 2000 MB. Never claim the larger limit unless
    # a custom/local Bot API endpoint has actually been configured.
    configured_limit = int(os.getenv("MAX_FILE_SIZE_MB", "2000" if telegram_api else "50"))
    upload_ceiling = 2000 if telegram_api else 50

    download_dir = os.getenv("DOWNLOAD_DIR", "").strip()
    x_cookies_file = os.getenv("X_COOKIES_FILE", "").strip()
    if x_cookies_file and not Path(x_cookies_file).expanduser().is_file():
        raise RuntimeError("X_COOKIES_FILE is set but does not point to a readable cookies.txt file.")
    threads_cookies_file = os.getenv("THREADS_COOKIES_FILE", "").strip()
    if threads_cookies_file and not Path(threads_cookies_file).expanduser().is_file():
        raise RuntimeError("THREADS_COOKIES_FILE is set but does not point to a readable cookies.txt file.")
    if download_dir:
        Path(download_dir).expanduser().mkdir(parents=True, exist_ok=True)

    return Settings(
        bot_token=token,
        allowed_telegram_user_ids=allowed_user_ids,
        max_file_size_mb=min(upload_ceiling, max(1, configured_limit)),
        download_timeout_seconds=max(30, int(os.getenv("DOWNLOAD_TIMEOUT_SECONDS", "1800"))),
        max_concurrent_downloads=max(1, int(os.getenv("MAX_CONCURRENT_DOWNLOADS", "1"))),
        max_concurrent_live_recordings=max(1, int(os.getenv("MAX_CONCURRENT_LIVE_RECORDINGS", "10"))),
        live_failed_job_retention_days=max(0, int(os.getenv("LIVE_FAILED_JOB_RETENTION_DAYS", "30"))),
        min_free_disk_mb=max(0, int(os.getenv("MIN_FREE_DISK_MB", "512"))),
        x_cookies_file=str(Path(x_cookies_file).expanduser()) if x_cookies_file else "",
        threads_cookies_file=str(Path(threads_cookies_file).expanduser()) if threads_cookies_file else "",
        download_dir=download_dir,
        default_user_agent=os.getenv("DEFAULT_USER_AGENT", "").strip(),
        download_proxy_urls=parse_download_proxy_urls(
            os.getenv("DOWNLOAD_PROXY_URLS", ""),
            os.getenv("DOWNLOAD_PROXY_URL", ""),
        ),
        download_proxy_domains=parse_download_proxy_domains(
            os.getenv("DOWNLOAD_PROXY_DOMAINS", "")
        ),
        telegram_base_url=_normalize_bot_api_url(telegram_api),
        telegram_base_file_url=_normalize_file_api_url(telegram_file_api or telegram_api),
    )
