from __future__ import annotations

import os
import sys

# Application credentials are only needed by the Telegram bot process. The
# yt-dlp worker runs third-party extractor code against untrusted sites, so it
# (and every child it spawns, e.g. FFmpeg) must not inherit them.
_SECRET_ENV_NAMES = frozenset({"BOT_TOKEN"})
_SECRET_ENV_PREFIXES = ("OCI_", "DOWNLOAD_PROXY")


def _scrub_application_secrets() -> None:
    names = [
        name for name in os.environ
        if name in _SECRET_ENV_NAMES or name.startswith(_SECRET_ENV_PREFIXES)
    ]
    if not names:
        return
    if os.name != "nt" and sys.executable:
        # Re-exec with a clean environment so the secrets are also gone from
        # /proc/self/environ, not only from os.environ. stdin/stdout/stderr
        # pipes are inherited unchanged, and the next run finds nothing to scrub.
        clean_env = {k: v for k, v in os.environ.items() if k not in names}
        try:
            os.execve(sys.executable, [sys.executable, *sys.argv], clean_env)
        except OSError:
            pass
    for name in names:
        os.environ.pop(name, None)


if __name__ == "__main__":
    _scrub_application_secrets()

import json
import traceback
from contextlib import redirect_stdout
from pathlib import Path

from downloader import DownloadResult, Downloader


def main() -> int:
    # Payload arrives on stdin so the selected proxy URL (with credentials)
    # never appears in the worker's argv / /proc cmdline. argv is still
    # accepted for manual invocation.
    raw = sys.argv[1] if len(sys.argv) > 1 else sys.stdin.read()
    payload = json.loads(raw)
    output_dir = Path(payload["output_dir"])
    downloader = Downloader(
        timeout_seconds=int(payload["timeout_seconds"]),
        user_agent=str(payload["user_agent"]),
        max_file_size_mb=int(payload["max_file_size_mb"]),
        download_dir=str(output_dir),
        cookies_file=str(payload.get("cookies_file") or ""),
        threads_cookies_file=str(payload.get("threads_cookies_file") or ""),
        progress_file=str(payload.get("progress_file") or ""),
    )
    url = str(payload["url"])
    # Host-specific handlers (including Snapchat) already ran in the bot
    # process before this worker was started; repeating them here only
    # doubled the requests for the same URL.
    # Keep stdout reserved for the single machine-readable result object.
    # Some extractor/dependency code may print diagnostics while extracting.
    with redirect_stdout(sys.stderr):
        result: DownloadResult = downloader.download_with_ytdlp(
            url, output_dir, proxy_url=str(payload.get("proxy_url") or "")
        )
    print(json.dumps({
        "path": str(result.path),
        "title": result.title,
        "engine": result.engine,
        "source_url": result.source_url,
    }))
    return 0


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except Exception:
        traceback.print_exc(file=sys.stderr)
        raise SystemExit(1)
