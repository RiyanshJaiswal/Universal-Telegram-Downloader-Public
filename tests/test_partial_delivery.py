from __future__ import annotations

import tempfile
import unittest
import zipfile
from pathlib import Path

from partial_delivery import completed_files, prepare_partial_uploads


class PartialRecoveryTests(unittest.TestCase):
    def test_five_completed_x_videos_become_one_zip(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            source = root / "x-profile-source"
            source.mkdir()
            for i in range(5):
                (source / f"video{i}.mp4").write_bytes(f"video{i}".encode())
            (source / "video5.mp4.part").write_bytes(b"partial")
            payloads, skipped = prepare_partial_uploads(root, 10 * 1024 * 1024)
            self.assertEqual(skipped, 0)
            self.assertEqual(len(payloads), 1)
            self.assertEqual(payloads[0][1], 5)
            with zipfile.ZipFile(payloads[0][0]) as archive:
                self.assertEqual(len(archive.namelist()), 5)
                self.assertEqual(archive.testzip(), None)

    def test_completed_bunkr_gofile_temp_files_and_valid_zip_recover(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            (root / ".gofile-1-photo.jpg").write_bytes(b"image")
            (root / ".bunkr-2-video.mp4").write_bytes(b"video")
            (root / "..gofile-3-incomplete.mp4.part").write_bytes(b"partial")
            with zipfile.ZipFile(root / "previous.zip", "w") as archive:
                archive.writestr("other.mp4", b"complete")
            payloads, _ = prepare_partial_uploads(root, 2 * 1024 * 1024)
            self.assertEqual(sum(count for _, count in payloads), 3)
            names = [path.name for path, _ in payloads]
            self.assertIn("previous.zip", names)
            archives = [p for p, n in payloads if p.name.startswith("stopped-download")]
            self.assertEqual(len(archives), 1)
            with zipfile.ZipFile(archives[0]) as archive:
                self.assertEqual(set(archive.namelist()), {"photo.jpg", "video.mp4"})

    def test_excludes_partials_invalid_zip_secrets_symlinks_and_sent_files(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            completed = root / "ready.mp4"
            completed.write_bytes(b"ready")
            (root / "invalid.zip").write_bytes(b"incomplete")
            (root / ".x-profile-cookies-secret.txt").write_text("secret")
            (root / ".bunkr-1-unfinished.mp4.part").write_bytes(b"partial")
            (root / "oversize.mp4").write_bytes(b"too large")
            (root / "link.mp4").symlink_to(completed)
            candidates, skipped = completed_files(root, max_bytes=5, delivered_paths={completed})
            self.assertEqual(candidates, [])
            self.assertEqual(skipped, 2)

    def test_small_disk_reserve_sends_raw_files_instead_of_zipping(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            for i in range(2):
                (root / f"clip{i}.mp4").write_bytes(b"video")
            payloads, _ = prepare_partial_uploads(root, 1024 * 1024, minimum_free_disk_mb=10**9)
            self.assertEqual(len(payloads), 2)
            self.assertTrue(all(path.suffix == ".mp4" for path, _ in payloads))


if __name__ == "__main__":
    unittest.main()
