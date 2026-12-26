"""Release artifact pack/verify/restore tests using temp directories."""
from __future__ import annotations

import importlib.util
import io
import json
import sqlite3
import tempfile
import unittest
from pathlib import Path
from unittest import mock

SPEC = importlib.util.spec_from_file_location(
    "release_artifacts", Path(__file__).resolve().parents[1] / "scripts" / "release_artifacts.py"
)
release = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(release)


class ReleaseTests(unittest.TestCase):
    def setUp(self) -> None:
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        silence = mock.patch("sys.stdout", new_callable=io.StringIO)
        silence.start()
        self.addCleanup(silence.stop)
        self.root = Path(self.temp.name)
        self.repo = self.root / "repo"
        self.transcripts = self.repo / "data" / "transcripts"
        self.group = self.transcripts / "lectures"
        self.group.mkdir(parents=True)
        self.db = self.repo / "data" / "pipeline.db"
        self.out = self.root / "release"
        self.dest = self.root / "destination"
        (self.group / "a.txt").write_text("new a", encoding="utf-8")
        (self.group / "b.srt").write_text("new b", encoding="utf-8")
        for name, value in (("REPO_ROOT", self.repo), ("TRANSCRIPTS_DIR", self.transcripts), ("DB_PATH", self.db)):
            patcher = mock.patch.object(release, name, value)
            patcher.start()
            self.addCleanup(patcher.stop)

    def test_pack_verify_and_restore_round_trip(self) -> None:
        manifest = release.package_artifacts(self.out, ["lectures"], include_db=False)
        self.assertEqual(manifest["schema_version"], 2)
        self.assertEqual(manifest["db_profile"], "public")
        release.restore_artifacts(self.out, self.dest)
        self.assertEqual((self.dest / "data/transcripts/lectures/a.txt").read_text(encoding="utf-8"), "new a")
        self.assertEqual((self.dest / "data/transcripts/lectures/b.srt").read_text(encoding="utf-8"), "new b")

    def test_sha256_mismatch_aborts_before_writing_destination(self) -> None:
        manifest = release.package_artifacts(self.out, ["lectures"], include_db=False)
        archive = self.out / manifest["assets"][-1]["name"]
        raw = archive.read_bytes()
        archive.write_bytes(bytes([raw[0] ^ 1]) + raw[1:])
        with self.assertRaisesRegex(RuntimeError, "SHA-256"):
            release.restore_artifacts(self.out, self.dest)
        self.assertFalse((self.dest / "data/transcripts/lectures/a.txt").exists())

    def test_public_db_export_strips_local_paths(self) -> None:
        import asr_pipeline as p

        db = p.StateDB(self.db)
        try:
            db.upsert_videos("lectures", [("v1", "Title", "/secret/local/video.mp4", "video.mp4", 10, 1.0)])
            db.update(1, published='{"audio_path":"/secret/cache"}', time_mapping='{"offset_sec":"5"}',
                      audio_sha256="private", source_sha256="private", source_version="host",
                      transcript_id="private", endpoint_id="private",receipt="private",writing="private")
            with db.conn:
                db.conn.execute("INSERT INTO cleanup VALUES ('private','private',1,'private')")
        finally:
            db.close()
        out_db = self.root / "public.db"
        release.export_clean_db(out_db, db_profile="public")
        conn = sqlite3.connect(str(out_db))
        try:
            row = conn.execute("SELECT video_path, video_rel_path FROM media_items").fetchone()
            self.assertEqual(row[0], "1/video.mp4")
            self.assertEqual(row[1], "video.mp4")
            extra = conn.execute("SELECT published,time_mapping,audio_sha256,source_sha256,"
                                 "source_version,transcript_id,endpoint_id,receipt,writing FROM media_items").fetchone()
            self.assertEqual(extra, (None,) * 9)
            self.assertIsNone(conn.execute(
                "SELECT name FROM sqlite_master WHERE name='cleanup'"
            ).fetchone())
        finally:
            conn.close()

    def test_unsafe_archive_path_rejected(self) -> None:
        with self.assertRaises(RuntimeError):
            release._safe_target(self.dest, "../escape.txt")
        with self.assertRaises(RuntimeError):
            release._safe_target(self.dest, "C:\\abs.txt")


if __name__ == "__main__":
    unittest.main()
