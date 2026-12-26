"""Recover completed, size-safe media from a cancelled download request.

Only inspect a per-request temporary directory. Never send partial transfer files,
cookies, logs, symlinks, or an archive without a readable ZIP directory.
"""
from __future__ import annotations

import os
import re
import shutil
import zipfile
from pathlib import Path

ALLOWED_EXTENSIONS = {
    ".mp4", ".mkv", ".webm", ".mov", ".m4v", ".avi", ".ts", ".m2ts",
    ".jpg", ".jpeg", ".png", ".gif", ".webp", ".avif", ".heic",
    ".zip", ".rar", ".7z", ".pdf",
    ".mp3", ".m4a", ".wav", ".flac", ".aac", ".ogg", ".opus",
}
INCOMPLETE_EXTENSIONS = {".part", ".tmp", ".ytdl", ".aria2", ".crdownload", ".download"}
COMPLETED_TEMP_NAME = re.compile(r"^\.(?:bunkr|gofile)-\d+-", re.IGNORECASE)


def completed_files(
    root: Path, max_bytes: int, delivered_paths: set[Path] | None = None
) -> tuple[list[tuple[Path, int]], int]:
    """Find completed files, returning (file, item_count) and number skipped."""
    if not root.is_dir():
        return [], 0
    base = root.resolve(strict=True)
    delivered = {path.resolve() for path in (delivered_paths or ())}
    found = []
    skipped = 0
    for path in sorted(root.rglob("*")):
        try:
            if path.is_symlink() or not path.is_file():
                continue
            resolved = path.resolve(strict=True)
            if not resolved.is_relative_to(base) or resolved in delivered:
                continue
            if path.name.startswith(".") and not COMPLETED_TEMP_NAME.match(path.name):
                continue
            if path.suffix.lower() in INCOMPLETE_EXTENSIONS:
                continue
            if path.suffix.lower() not in ALLOWED_EXTENSIONS:
                continue
            size = resolved.stat().st_size
            if not 0 < size <= max_bytes:
                skipped += 1
                continue
            item_count = 1
            if path.suffix.lower() == ".zip":
                # A cancelled writer may leave an incomplete ZIP. Never forward it.
                with zipfile.ZipFile(resolved) as archive:
                    members = [entry for entry in archive.infolist() if not entry.is_dir()]
                    if not members:
                        skipped += 1
                        continue
                    item_count = len(members)
            found.append((resolved, item_count))
        except (OSError, ValueError, zipfile.BadZipFile, EOFError):
            skipped += 1
    return found, skipped


def _archive_name(root: Path, path: Path) -> str:
    name = str(path.relative_to(root)).replace(os.sep, "/")
    if COMPLETED_TEMP_NAME.match(path.name):
        cleaned = COMPLETED_TEMP_NAME.sub("", path.name)
        name = cleaned or path.name.lstrip(".")
    return name


def _create_recovery_archive(
    root: Path, chunk: list[Path], number: int, max_bytes: int
) -> Path:
    path = root / f"stopped-download-part-{number:03d}.zip"
    temporary = path.with_suffix(".zip.tmp")
    try:
        with zipfile.ZipFile(temporary, "w", compression=zipfile.ZIP_STORED, allowZip64=True) as archive:
            for source in chunk:
                archive.write(source, arcname=_archive_name(root, source))
        if temporary.stat().st_size > max_bytes:
            raise ValueError("Recovered ZIP exceeds the Telegram upload size limit")
        os.replace(temporary, path)
        return path
    finally:
        temporary.unlink(missing_ok=True)


def prepare_partial_uploads(
    root: Path,
    max_bytes: int,
    delivered_paths: set[Path] | None = None,
    minimum_free_disk_mb: int = 0,
) -> tuple[list[tuple[Path, int]], int]:
    """Return uploadable files / ZIP parts without deleting original media.

    Each returned payload stays below the configured Telegram file-size limit.
    If ZIP packaging would violate the free-space reserve, send raw files instead.
    """
    if max_bytes <= 0:
        raise ValueError("Maximum upload size must be positive")
    completed, skipped = completed_files(root, max_bytes, delivered_paths)
    existing_archives = [(p, n) for p, n in completed if p.suffix.lower() == ".zip"]
    raw = [p for p, _ in completed if p.suffix.lower() != ".zip"]
    if len(raw) <= 1:
        return existing_archives + [(path, 1) for path in raw], skipped

    reserve = min(1024 * 1024, max(4096, max_bytes // 50))
    budget = max_bytes - reserve
    if budget < 1:
        return existing_archives + [(path, 1) for path in raw], skipped

    # Do not use extra disk space for packaging if it risks full-disk failure.
    try:
        free = shutil.disk_usage(root).free
    except OSError:
        free = 0
    if free < sum(path.stat().st_size for path in raw) + minimum_free_disk_mb * 1024 * 1024:
        return existing_archives + [(path, 1) for path in raw], skipped

    payloads = list(existing_archives)
    chunks: list[list[Path]] = []
    chunk = []
    chunk_size = 0
    for path in raw:
        estimate = path.stat().st_size + 4096
        if estimate > budget:
            if chunk:
                chunks.append(chunk)
                chunk = []
                chunk_size = 0
            chunks.append([path])
            continue
        if chunk and chunk_size + estimate > budget:
            chunks.append(chunk)
            chunk = []
            chunk_size = 0
        chunk.append(path)
        chunk_size += estimate
    if chunk:
        chunks.append(chunk)

    for index, files in enumerate(chunks, 1):
        if len(files) == 1:
            payloads.append((files[0], 1))
            continue
        try:
            payloads.append((_create_recovery_archive(root, files, index, max_bytes), len(files)))
        except (OSError, ValueError):
            # If ZIP creation fails, do not lose the completed originals.
            payloads.extend((file, 1) for file in files)
    return payloads, skipped
