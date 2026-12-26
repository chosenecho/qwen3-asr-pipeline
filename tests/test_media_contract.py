"""P1 media identity, frame time and v2 migration regressions."""

import contextlib
import hashlib
import json
import os
import shutil
import sqlite3
import subprocess
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from test_asr_cli import CommandFixture

import asr_cli as cli
import asr_media as media
import asr_pipeline as core


class Migration(unittest.TestCase):
    def setUp(self):
        tmp = self.enterContext(tempfile.TemporaryDirectory())
        self.path = Path(tmp).resolve() / "state.db"
        with contextlib.closing(sqlite3.connect(self.path)) as db, db:
            db.executescript(core.SCHEMA_V2)
            db.execute("""INSERT INTO media_items (source_group, video_id, video_path,
                video_rel_path, asr_status, asr_task_id, asr_fingerprint, asr_phase)
                VALUES ('g','v','f','f','running','task','request','polling')""")

    def test_read_and_upgrade_once(self):
        old = self.path.read_bytes()
        (row,) = cli.read_rows(self.path)
        self.assertEqual(self.path.read_bytes(), old)
        self.assertEqual(list(self.path.parent.iterdir()), [self.path])
        for _ in range(2):
            with contextlib.closing(core.StateDB(self.path)) as db:
                self.assertEqual(core.validate_schema(db.conn), 5)
                (current,) = db.all_items()
                self.assertEqual([current[k] for k in dict(row)], list(row))
                self.assertIsNone(current["source_sha256"])
                with self.assertRaises(ValueError):
                    db.mark_audio_done(
                        1, preset="copy", audio_path=self.path, duration_sec=1
                    )
        (backup,) = self.path.parent.glob("*.bak")
        self.assertEqual(cli.read_rows(backup), [row])

    def test_upgrade_v4_preserves_inflight_strict_fingerprint(self):
        with contextlib.closing(sqlite3.connect(self.path)) as db, db:
            for stmt in core.UPGRADE + core.DELIVERY:
                db.execute(stmt)
            db.execute("PRAGMA user_version=4")
        (old,) = cli.read_rows(self.path)
        with contextlib.closing(core.StateDB(self.path)) as db:
            (row,) = db.all_items()
            self.assertEqual(row["allow_partial_alignment"], 0)
            self.assertEqual(row["alignment_conflict"], 0)
            self.assertEqual(row["asr_fingerprint"], old["asr_fingerprint"])
            self.assertEqual(row["asr_task_id"], old["asr_task_id"])
        (backup,) = self.path.parent.glob("*.v4-*.bak")
        self.assertEqual(cli.read_rows(backup), [old])

    def test_transaction_failure_rolls_back_columns(self):
        old = cli.read_rows(self.path)
        with (
            patch.object(core, "UPGRADE", [core.UPGRADE[0], "invalid SQL"]),
            self.assertRaises(sqlite3.OperationalError),
        ):
            core.StateDB(self.path)
        self.assertEqual(cli.read_rows(self.path), old)

    def test_same_index_name_wrong_columns(self):
        with contextlib.closing(sqlite3.connect(self.path)) as db:
            db.executescript(
                "DROP INDEX by_group; CREATE INDEX by_group ON media_items(id)"
            )
        with self.assertRaises(ValueError):
            core.StateDB(self.path)
        self.assertFalse(list(self.path.parent.glob("*.bak")))


class Identity(CommandFixture):
    def row(self):
        return cli.read_rows(self.out / ".asr/state.db")[0]

    def test_skip_and_explicit_hash(self):
        self.call()
        previous = self.row()
        self.assertEqual(
            previous["source_sha256"], hashlib.sha256(b"original").hexdigest()
        )
        self.assertEqual(previous["source_sha256"], previous["audio_sha256"])
        self.calls.clear()
        with patch.object(media, "digest", side_effect=AssertionError):
            self.call("--dry-run")
            self.call()
        st = self.audio.stat()
        self.audio.write_bytes(b"replaced")
        os.utime(self.audio, ns=(st.st_atime_ns, st.st_mtime_ns))
        self.assertIn("原件摘要不符", self.call("--verify-source", code=2))
        self.assertEqual(self.row()["published"], previous["published"])
        self.assertFalse(self.calls)

    def test_changed_during_digest(self):
        fn = hashlib.file_digest

        def change(f, algorithm):
            result = fn(f, algorithm)
            self.audio.write_bytes(b"changed")
            return result

        with patch.object(hashlib, "file_digest", change):
            self.call(code=2)
        self.assertFalse(self.calls)

    def test_changed_during_extract(self):
        self.audio = self.audio.rename(self.src / "video.mp4")

        def change(*args):
            result = self.encode(*args)
            self.audio.write_bytes(b"different")
            return result

        with patch.object(media, "extract", change):
            self.call(code=2)
        self.assertFalse(self.calls)
        self.assertIsNone(self.row()["source_sha256"])

    def test_change_during_upload_or_poll(self):
        for where in ["POST", "GET"]:
            with self.subTest(where=where):
                folder = self.root / where

                def change(method, url, where=where, **kw):
                    if method == where and url != "/health":
                        self.audio.write_bytes(self.audio.read_bytes() + b"x")
                    return self.http(method, url, **kw)

                self.calls.clear()
                with patch.object(cli.Client, "request", side_effect=change):
                    self.call("-o", str(folder), code=2)
                self.assertEqual(self.calls.count("POST"), 1)
                self.assertNotIn("DELETE", self.calls)
                self.assertFalse(list(folder.glob("*.json")))
                self.assertEqual(
                    cli.read_rows(folder / ".asr/state.db")[0]["asr_task_id"], "saved"
                )

    def test_cache_replacement_and_preserved_publication(self):
        self.audio = self.audio.rename(self.src / "video.mp4")
        self.call("--keep-audio")
        previous = self.row()
        path = Path(previous["audio_path"])
        st = path.stat()
        path.write_bytes(b"invalid")
        os.utime(path, ns=(st.st_atime_ns, st.st_mtime_ns))
        self.interrupt = True
        self.call("--overwrite", code=130)
        self.assertEqual(self.encodes, 2)
        self.assertEqual(previous["published"], self.row()["published"])
        self.assertEqual(self.row()["asr_task_id"], "saved")

    def test_resume_leaves_replaced_cache_untouched(self):
        self.audio = self.audio.rename(self.src / "video.mp4")
        self.interrupt = True
        self.call(code=130)
        path = Path(self.row()["audio_path"])
        st = path.stat()
        other = path.with_suffix(".tmp")
        other.write_bytes(b"changed")
        os.utime(other, ns=(st.st_atime_ns, st.st_mtime_ns))
        other.replace(path)
        self.interrupt = False
        self.calls.clear()
        self.call()
        self.assertEqual(self.calls, ["GET", "DELETE"])
        self.assertEqual(path.read_bytes(), b"changed")

    def test_upload_cache_changed_after_submit_cannot_be_resumed(self):
        self.audio = self.audio.rename(self.src / "video.mp4")

        def send(path):
            path.write_bytes(b"new payload")
            return "original-task"

        with patch.object(cli.Client, "submit", side_effect=send):
            self.call(code=2)
        self.assertEqual(self.row()["asr_phase"], "upload_conflict")
        Path(self.row()["audio_path"]).unlink()
        self.assertIn("请求冲突", self.call(code=2))
        self.assertFalse(self.calls)
        self.assertEqual(self.row()["asr_task_id"], "original-task")


@unittest.skipUnless(
    shutil.which("ffmpeg") and shutil.which("ffprobe"), "requires FFmpeg"
)
class Clock(unittest.TestCase):
    def setUp(self):
        self.root = Path(self.enterContext(tempfile.TemporaryDirectory()))

    def prepare(self, *args):
        path = self.root / "source.mkv"
        subprocess.run(
            [
                "ffmpeg",
                "-v",
                "error",
                "-y",
                "-f",
                "lavfi",
                "-i",
                "color=size=32x32:rate=5:duration=8",
                "-f",
                "lavfi",
                "-i",
                "sine=sample_rate=16000:duration=3",
                "-c:v",
                "ffv1",
                "-c:a",
                "flac",
                "-avoid_negative_ts",
                "disabled",
                *args,
                path,
            ],
            check=True,
        )
        return media.prepare(
            {
                "video_path": str(path),
                "source_fingerprint": core.stamp(path),
                "id": 1,
                "audio_path": None,
                "asr_task_id": None,
            },
            self.root / "cache",
        )

    def test_delay_and_silence(self):
        for expr, offset, seconds in [
            ("asetpts=PTS+5/TB", 5, 3),
            ("adelay=5000:all=1", 0, 8),
            ("asetpts=PTS+0.5/TB", 0.5, 3),
        ]:
            out = self.prepare("-af", expr)
            evidence = out.evidence
            self.assertEqual(evidence["source_duration_ms"], 8000)
            self.assertEqual(evidence["audio_stream_index"], 1)
            self.assertEqual(out.seconds, seconds)
            mapping = json.loads(evidence["time_mapping"])
            self.assertEqual(
                media.milliseconds("0.0005", mapping["offset_sec"]), offset * 1000
            )
            self.assertEqual(
                media.milliseconds("0.0015", mapping["offset_sec"]), offset * 1000 + 2
            )

    def test_fractional_origin_uses_matching_precision(self):
        path = self.root / "fractional.ts"
        subprocess.run(
            [
                "ffmpeg",
                "-v",
                "error",
                "-f",
                "lavfi",
                "-i",
                "sine=sample_rate=48000:duration=1",
                "-c:a",
                "aac",
                "-output_ts_offset",
                "1.0001",
                path,
            ],
            check=True,
        )
        info = media.probe(path)
        mapping, _ = media.timeline(path, info)
        self.assertEqual(mapping["method"], "pts")
        self.assertEqual(float(mapping["offset_sec"]), 0)

    def test_reject_discontinuity(self):
        for expr in [
            "asetpts=PTS-1/TB",
            "asetpts=PTS*1.02",
            r"asetpts=PTS+if(gte(T\,1)\,0.5/TB\,0)",
        ]:
            with self.assertRaisesRegex(ValueError, "零点|跳变|漂移"):
                self.prepare("-af", expr)

    def test_dual_audio_default_second(self):
        path = self.root / "dual.m4a"
        subprocess.run(
            [
                "ffmpeg",
                "-v",
                "error",
                "-f",
                "lavfi",
                "-i",
                "sine=frequency=440:duration=2",
                "-f",
                "lavfi",
                "-i",
                "sine=frequency=880:duration=2",
                "-map",
                "0:a:0",
                "-map",
                "1:a:0",
                "-disposition:a:0",
                "0",
                "-disposition:a:1",
                "default",
                "-c:a",
                "aac",
                path,
            ],
            check=True,
        )
        out = media.prepare(
            {
                "video_path": str(path),
                "source_fingerprint": core.stamp(path),
                "id": 1,
                "audio_path": None,
                "asr_task_id": None,
            },
            self.root / "cache",
        )
        self.assertEqual(out.preset, "copy")
        self.assertEqual(len(media.probe(out.path).tracks), 1)

        def decode(source, *mapping):
            return subprocess.check_output(
                [
                    "ffmpeg",
                    "-v",
                    "error",
                    "-i",
                    source,
                    *mapping,
                    "-ac",
                    "1",
                    "-ar",
                    "16000",
                    "-f",
                    "s16le",
                    "pipe:1",
                ]
            )

        self.assertEqual(decode(out.path), decode(path, "-map", "0:a:0"))
        self.assertNotEqual(decode(out.path), decode(path))
