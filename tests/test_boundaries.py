"""File, network, recovery and process boundaries for the v2 pipeline."""
import contextlib
import io
import os
import sqlite3
import tempfile
import threading
import unittest
import urllib.error
from email.utils import formatdate
from pathlib import Path
from unittest.mock import patch

from hypothesis import given, strategies as st

import asr_pipeline as p
from test_properties import fixture, success, small


class Boundaries(unittest.TestCase):
    @small
    @given(st.sampled_from(["media_items", "snapshot_metadata", "foreign_schema"]), st.integers(0, 10))
    def test_reject_foreign(self, table, version):
        with tempfile.TemporaryDirectory() as d:
            path = Path(d) / "db"
            with contextlib.closing(sqlite3.connect(path)) as conn:
                conn.executescript(f"CREATE TABLE {table}(a); INSERT INTO {table} VALUES(42); PRAGMA user_version={version}")
            before = path.read_bytes()
            with self.assertRaises(ValueError):
                p.StateDB(path)
            self.assertEqual(before, path.read_bytes())

    @given(st.sampled_from(["../x", "x/../b", "/abs", "z:foo", ".."]))
    def test_traversal(self, bad):
        for group, name in [("g", bad), (bad, "a.mp4")]:
            with self.assertRaises(ValueError):
                p.build_output_paths(Path("out"), group, name)

    @given(st.integers(1, 300), st.booleans())
    def test_retry_after(self, delay, date):
        header = formatdate(100000+delay, usegmt=True) if date else str(delay)
        error = urllib.error.HTTPError("http://test", 429, "slow", {"Retry-After": header}, io.BytesIO(b"slow"))
        with patch("time.time", return_value=100000), patch("urllib.request.urlopen", side_effect=error):
            with self.assertRaises(p.AsrHttpError) as ctx:
                p._http_request("GET", "http://test")
            self.assertEqual((ctx.exception.status, ctx.exception.retry_after), (429, delay))

    @small
    @given(st.integers(1, 5))
    def test_poll_backoff(self, delay):
        waits = []
        calls = []
        def transport(method, url, **kwargs):
            calls.append(method)
            if len(calls) == 1:
                raise p.AsrHttpError(429, "retry", delay)
            return 200, success, ""
        args = p.build_parser().parse_args(["transcribe"])
        ep = p.resolve_asr_endpoint(url="http://test")
        client = p.AsrClient(ep, args, threading.Event(), transport, waits.append)
        self.assertEqual(client.poll("t", None, 1)[0], "fresh")
        self.assertEqual((calls, waits), (["GET", "GET"], [delay]))

    @small
    @given(st.sampled_from(["--save-json", "--include-words", "--language"]))
    def test_changed_request(self, flag):
        with fixture() as f:
            self.assertEqual(f.run(), 0)
            f.calls.clear()
            options = [flag, "en"] if flag == "--language" else [flag]
            if flag == "--save-json":
                self.assertNotEqual(f.run(*options), 0)
                self.assertFalse(f.calls)
                self.assertEqual(f.row()["asr_status"], "done")
                options.append("--overwrite")
            self.assertEqual(f.run(*options), 0)
            self.assertEqual(f.calls.count(("POST", "tasks")), 1)

    @small
    @given(st.booleans())
    def test_watch_added(self, collision):
        with fixture() as f:
            original = f.http
            def insert(*args, **kw):
                if not f.calls:
                    with contextlib.closing(p.StateDB(f.db)) as db:
                        record = ("b", "b", str(f.root/"b.mp4"), "a.mkv" if collision else "b.mp4", 3, 1)
                        if collision:
                            with self.assertRaises(sqlite3.IntegrityError):
                                db.upsert_videos("g", [record])
                        else:
                            db.upsert_videos("g", [record])
                            db.mark_audio_done(2, preset="copy", audio_path=f.audio, duration_sec=1)
                return original(*args, **kw)
            f.http = insert
            self.assertEqual(f.run("--watch", "--watch-interval", "0.01", "--mode", "sync",
                                   "--concurrency", "1", "--prefetch", "0"), 0)
            self.assertEqual(len(f.calls), 1 if collision else 2)
            self.assertEqual(f.txt.read_text(), "fresh\n")

    @small
    @given(st.booleans())
    def test_pi_files(self, overwrite):
        with fixture() as f:
            f.txt.parent.mkdir(parents=True)
            f.txt.write_text("pi")
            f.txt.with_suffix(".srt").write_text("pi")
            self.assertEqual(f.run(*(["--overwrite"] if overwrite else [])), 0)
            self.assertEqual(bool(f.calls), overwrite)
            self.assertEqual(f.txt.read_text(), "fresh\n" if overwrite else "pi")

    @small
    @given(st.booleans())
    def test_retry_failed(self, retry):
        with fixture() as f:
            f.fail = "bad"
            self.assertNotEqual(f.run("--mode", "sync"), 0)
            self.assertFalse(f.txt.exists())
            f.fail = ""
            f.calls.clear()
            self.assertEqual(f.run(*([] if retry else ["--no-retry-failed"])), 0)
            self.assertEqual(bool(f.calls), retry)
            self.assertEqual(f.txt.exists(), retry)

    def test_endpoint_credentials_scoped(self):
        with patch.dict(os.environ, {"ASR_API_KEY": "private", "ASR_BASE_URL": "http://local"}, clear=True):
            self.assertEqual(p.resolve_asr_endpoint().api_key, "private")
            self.assertFalse(p.resolve_asr_endpoint(url="http://elsewhere").api_key)
