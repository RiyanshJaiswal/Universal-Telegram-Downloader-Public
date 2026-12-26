from __future__ import annotations

import json
import os
import shutil
import subprocess
import tempfile
import unittest
from pathlib import Path

from downloader import Downloader, LiveJob


class LiveRecordingFFmpegSmokeTests(unittest.IsolatedAsyncioTestCase):
    """Exercise the real FFmpeg remux/transcode path when binaries are installed."""

    @classmethod
    def setUpClass(cls) -> None:
        super().setUpClass()
        strict = os.environ.get("UTD_REQUIRE_FFMPEG_SMOKE") == "1"
        ffmpeg = shutil.which("ffmpeg")
        ffprobe = shutil.which("ffprobe")
        if not ffmpeg or not ffprobe:
            message = "ffmpeg/ffprobe are unavailable; skipping media finalization smoke tests"
            if strict:
                raise RuntimeError(message)
            raise unittest.SkipTest(message)

        encoders = subprocess.run(
            [ffmpeg, "-hide_banner", "-encoders"],
            capture_output=True,
            text=True,
            check=False,
            timeout=15,
        )
        if encoders.returncode != 0 or "libx264" not in encoders.stdout:
            message = "FFmpeg does not expose the libx264 encoder required by live recording"
            if strict:
                raise RuntimeError(message)
            raise unittest.SkipTest(message)

    def setUp(self) -> None:
        self.temp_dir = tempfile.TemporaryDirectory(prefix="utd-ffmpeg-smoke-")
        self.root = Path(self.temp_dir.name)
        self.output_dir = self.root / "job"
        self.output_dir.mkdir()

    def tearDown(self) -> None:
        self.temp_dir.cleanup()

    def _create_transport_stream(self, name: str) -> Path:
        source = self.root / name
        completed = subprocess.run(
            [
                "ffmpeg",
                "-hide_banner",
                "-loglevel",
                "error",
                "-f",
                "lavfi",
                "-i",
                "testsrc2=size=640x360:rate=25",
                "-f",
                "lavfi",
                "-i",
                "sine=frequency=1000:sample_rate=44100",
                "-t",
                "2.4",
                "-map",
                "0:v:0",
                "-map",
                "1:a:0",
                "-c:v",
                "libx264",
                "-preset",
                "ultrafast",
                "-pix_fmt",
                "yuv420p",
                "-c:a",
                "aac",
                "-b:a",
                "96k",
                "-f",
                "mpegts",
                str(source),
            ],
            capture_output=True,
            text=True,
            check=False,
            timeout=30,
        )
        self.assertEqual(
            completed.returncode,
            0,
            f"Could not generate the local TS fixture: {completed.stderr[-1500:]}",
        )
        self.assertGreater(source.stat().st_size, 0)
        return source

    async def _finalize_and_probe(self, quality: str, name: str) -> tuple[Path, list[dict]]:
        source = self._create_transport_stream(f"{name}.ts")
        job = LiveJob(
            job_id=name,
            process=None,
            output_dir=self.output_dir,
            source_url="https://example.invalid/live",
            title="FFmpeg smoke test",
            log_path=self.output_dir / "live.log",
            quality=quality,
        )
        downloader = Downloader(
            timeout_seconds=45,
            max_file_size_mb=50,
            download_dir=str(self.root),
        )
        result = await downloader.finalize_live_recording(source, job)
        self.assertTrue(result.path.is_file())
        self.assertGreater(result.path.stat().st_size, 0)
        self.assertFalse(source.exists(), "successful finalization should remove the TS source")

        probe = subprocess.run(
            [
                "ffprobe",
                "-v",
                "error",
                "-show_entries",
                "stream=codec_type,codec_name,width,height",
                "-of",
                "json",
                str(result.path),
            ],
            capture_output=True,
            text=True,
            check=False,
            timeout=15,
        )
        self.assertEqual(probe.returncode, 0, probe.stderr[-1500:])
        streams = json.loads(probe.stdout).get("streams", [])
        return result.path, streams

    async def test_original_quality_remux_produces_playable_mp4(self) -> None:
        output, streams = await self._finalize_and_probe("original", "original")
        video = next(stream for stream in streams if stream.get("codec_type") == "video")
        audio = next(stream for stream in streams if stream.get("codec_type") == "audio")

        self.assertEqual(video["codec_name"], "h264")
        self.assertEqual((video["width"], video["height"]), (640, 360))
        self.assertEqual(audio["codec_name"], "aac")
        self.assertEqual(output.suffix, ".mp4")

    async def test_720p_quality_transcodes_to_requested_height(self) -> None:
        _, streams = await self._finalize_and_probe("720p", "quality-720p")
        video = next(stream for stream in streams if stream.get("codec_type") == "video")
        audio = next(stream for stream in streams if stream.get("codec_type") == "audio")

        self.assertEqual(video["codec_name"], "h264")
        self.assertEqual((video["width"], video["height"]), (1280, 720))
        self.assertEqual(audio["codec_name"], "aac")


if __name__ == "__main__":
    unittest.main()
