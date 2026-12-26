"""Properties exercise the real SQLite database and CLI with an offline transport."""
import contextlib
import concurrent.futures
import io
import json
import os
import sqlite3
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from hypothesis import example, given, settings, strategies as st
from hypothesis.stateful import RuleBasedStateMachine, invariant, precondition, rule

import asr_pipeline as p

small = settings(max_examples=8, deadline=None)
names = st.text("abc中文 _-.012", min_size=1, max_size=16)
success = b'{"status":"completed","text":"fresh"}'


class Fixture:
    def __init__(self):
        self.temp = tempfile.TemporaryDirectory()
        self.root = Path(self.temp.name).resolve()
        self.db = self.root / "db"
        self.audio = self.root / "a.mp3"
        self.audio.write_bytes(b"abc")
        self.out = self.root / "out"
        self.txt = self.out / "g/a.txt"
        self.calls = []
        self.fail = ""
        with contextlib.closing(p.StateDB(self.db)) as db:
            db.upsert_videos("g", [("a", "a", str(self.root/"a.mp4"), "a.mp4", 3, 1)])
            db.mark_audio_done(1, preset="asr-mp3", audio_path=self.audio,
                               audio_format="mp3", audio_size_bytes=3, duration_sec=200)

    def sql(self, query):
        with contextlib.closing(sqlite3.connect(self.db)) as c, c:
            c.row_factory = sqlite3.Row
            return c.execute(query).fetchone()

    def row(self):
        return self.sql("SELECT * FROM media_items WHERE id=1")

    def http(self, method, url, **kw):
        self.calls.append((method, url.rsplit("/", 1)[1]))
        if method == self.fail:
            raise TimeoutError("injected")
        if url.endswith("/tasks"):
            if self.fail == "disabled":
                raise p.AsrHttpError(503, "ASYNC_TASKS_DISABLED")
            return 202, b'{"task_id":"known"}', ""
        if self.fail == "bad":
            return 200, b'{"status":"failed","text":"bad"}', ""
        return 200, success, ""

    def run(self, *options, command="transcribe"):
        opts = ["--db", str(self.db), command]
        if command == "transcribe":
            opts += ["--url", "http://fixture.local", "--poll-retries", "0", "--poll-interval", "0"]
        if command in ("transcribe", "reconcile"):
            opts += ["--output-dir", str(self.out)]
        a = p.build_parser().parse_args(opts + list(options))
        with (patch.object(p, "_http_request", self.http), contextlib.redirect_stdout(io.StringIO()),
              contextlib.redirect_stderr(io.StringIO())):
            return a.func(a)


@contextlib.contextmanager
def fixture():
    f = Fixture()
    try:
        yield f
    finally:
        f.temp.cleanup()


class Properties(unittest.TestCase):
    def test_json_overwrite(self):
        for missing in (False, True):
            with self.subTest(missing=missing), fixture() as f:
                self.assertEqual(f.run("--save-json"), 0)
                raw = Path(f.row()["json_path"])
                if missing:
                    raw.unlink()
                with patch(__name__ + ".success", b'{"status":"completed","text":"updated"}'):
                    self.assertEqual(f.run("--overwrite", "--language", "en"), 0)
                row = f.row()
                self.assertEqual(row["json_path"], str(raw))
                self.assertEqual(json.loads(raw.read_bytes())["text"], "updated")
                self.assertEqual(f.txt.read_text(), "updated\n")
                self.assertEqual(set(json.loads(row["digests"])), {"txt", "srt", "json"})
                raw.write_text("stale")
                self.assertEqual(f.run("--apply", command="reconcile"), 0)
                self.assertEqual(f.row()["asr_status"], "pending")

    def test_json_overwrite_resume(self):
        with fixture() as f:
            self.assertEqual(f.run("--save-json"), 0)
            raw = Path(f.row()["json_path"])
            raw.unlink()
            replace = os.replace
            def interrupt(src, dest):
                if dest == raw:
                    raise OSError("interrupted JSON replacement")
                replace(src, dest)
            with patch.object(os, "replace", interrupt):
                self.assertEqual(f.run("--overwrite"), 2)
            self.assertEqual(f.row()["asr_task_id"], "known")
            f.calls.clear()
            self.assertEqual(f.run(), 0)
            self.assertEqual(f.calls, [("GET", "known"), ("DELETE", "known")])
            self.assertTrue(raw.is_file())

    def test_overwrite_cannot_drop_unresolved_request(self):
        for failure in ("POST", "GET"):
            with self.subTest(failure=failure), fixture() as f:
                f.fail = failure
                self.assertEqual(f.run(), 2)
                before = f.row()
                f.fail = ""
                f.calls.clear()
                self.assertEqual(f.run("--overwrite"), 2)
                self.assertEqual(f.row(), before)
                self.assertFalse(f.calls)

    def test_reconcile_active(self):
        for failure in ("POST", "GET", "submitting", "sync"):
            with self.subTest(failure=failure), fixture() as f:
                if failure in ("POST", "GET"):
                    f.fail = failure
                    self.assertEqual(f.run(), 2)
                else:
                    f.sql(f"UPDATE media_items SET asr_phase='{failure}', asr_status='running'")
                before = f.row()
                if failure == "GET":
                    (f.root / "a.mp4").write_bytes(b"changed")
                else:
                    f.audio.unlink()
                for flags in ([], ["--apply"]):
                    self.assertEqual(f.run(*flags, command="reconcile"), 2)
                    self.assertEqual(f.row(), before)
                f.calls.clear()
                f.run()
                self.assertNotIn(("POST", "tasks"), f.calls)

    def test_reconcile_changed_after_scan(self):
        with fixture() as f:
            f.audio.unlink()
            original = p.StateDB.all_items
            def scan(db, group):
                rows = original(db, group)
                f.sql("UPDATE media_items SET asr_phase='submission_unknown'")
                return rows
            with patch.object(p.StateDB, "all_items", scan):
                self.assertEqual(f.run("--apply", command="reconcile"), 2)
            self.assertEqual(f.row()["asr_phase"], "submission_unknown")

    @given(st.sampled_from([{}, [], {"data": {}}, {"text": 5}, {"success": False, "text": "x"},
                            {"segments": "bad"}, {"words": []}]))
    def test_missing_result(self, payload):
        with self.assertRaises(p.AsrProtocolError):
            p._extract_segments_and_text(payload)

    @small
    @given(st.booleans(), st.integers(0, 2))
    def test_overwrite_restart(self, save, prefetch):
        with fixture() as f:
            flags = ["--save-json"] if save else []
            self.assertEqual(f.run("--mode", "sync", *flags), 0)
            f.fail = "GET"
            self.assertNotEqual(f.run("--overwrite", "--prefetch", str(prefetch), *flags), 0)
            f.calls.clear()
            f.fail = ""
            self.assertEqual(f.run(*flags), 0)
            self.assertEqual(f.calls, [("GET", "known"), ("DELETE", "known")])

    @small
    @given(st.booleans(), st.sampled_from(["txt", "srt", "json"]))
    def test_partial_write_resume(self, sync, ext):
        with fixture() as f:
            mode = "sync" if sync else "async"
            flags = ["--mode", mode, "--save-json"]
            replace = os.replace
            def fail(src, dest):
                if dest.suffix == "."+ext:
                    raise OSError("power cut")
                replace(src, dest)
            with patch.object(os, "replace", fail):
                self.assertNotEqual(f.run(*flags), 0)
            self.assertNotEqual(f.row()["asr_status"], "done")
            f.calls.clear()
            self.assertEqual(f.run(*flags), 0)
            self.assertEqual(f.calls[0][0], "POST" if sync else "GET")
            self.assertEqual(f.row()["asr_status"], "done")

    @small
    @given(st.booleans(), st.booleans(), st.booleans())
    @example(False, False, True)
    def test_local_commit(self, reconcile, corrupt, sync):
        with fixture() as f:
            mode = "sync" if sync else "async"
            with patch.object(p, "finish", side_effect=sqlite3.OperationalError("busy")):
                self.assertNotEqual(f.run("--mode", mode), 0)
            self.assertEqual(f.row()["asr_task_id"], None if sync else "known")
            if corrupt:
                f.txt.write_text("stale")
            f.calls.clear()
            if reconcile:
                self.assertEqual(f.run(command="reconcile"), 0)
                self.assertNotEqual(f.row()["asr_status"], "done")
                self.assertEqual(f.run("--apply", command="reconcile"), 0)
            self.assertEqual(f.run("--mode", mode), 0)
            self.assertEqual(f.row()["asr_status"], "done")
            expected = [("POST", "transcribe")] if sync else [("GET", "known"), ("DELETE", "known")]
            self.assertEqual(f.calls, expected if corrupt else [])

    @small
    @given(st.sampled_from(["audio", "asr"]), st.booleans())
    def test_reset_and_changed_source(self, stage, changed):
        with fixture() as f:
            self.assertEqual(f.run(), 0)
            if changed:
                with contextlib.closing(p.StateDB(f.db)) as db:
                    db.upsert_videos("g", [("a", "a", str(f.root/"a.mp4"), "a.mp4", 7, 11)])
            else:
                self.assertEqual(f.run("--stage", stage, "--status", "done", command="reset"), 0)
            r = f.row()
            self.assertEqual(r["audio_status"], "pending" if changed or stage == "audio" else "done")
            self.assertEqual(r["asr_status"], "pending")
            self.assertIsNone(r["digests"])

    @small
    @given(st.sampled_from([".mkv", ".mp4", ".MP4"]))
    def test_concurrent_registration(self, suffix):
        with fixture() as f:
            def register(i):
                with contextlib.closing(p.StateDB(f.db)) as db:
                    try:
                        db.upsert_videos("g", [(str(i), "b", str(f.root/f"{i}.mp4"),
                                                "b"+(suffix if i else ".mp4"), 1, 1)])
                    except sqlite3.IntegrityError:
                        return False
                    return True
            with concurrent.futures.ThreadPoolExecutor(2) as pool:
                self.assertEqual(sum(pool.map(register, [0, 1])), 1)
            with p.stage_lock(f.db, "transcribe"), self.assertRaises(RuntimeError):
                f.run("--overwrite")
            self.assertFalse(f.calls)

    @given(names, st.sampled_from([".mp4", ".MKV", ".mp3", ""]), st.integers(1, 100))
    def test_stem(self, title, suffix, i):
        stem = f"v{title}.2.0 [BVabcdef_p{i}]"
        paths = p.build_output_paths(Path("out"), "g", stem+suffix, True)
        for key, file in paths.items():
            self.assertEqual(file.name, stem+"."+key)
        self.assertEqual(p.build_audio_output_path(Path("a"), stem+suffix, ".wav").name, stem+".wav")

    @given(st.sampled_from(["failed", "cancelled", "error", "canceled"]), st.text(),
           st.lists(st.sampled_from(["result", "output", "data"]), max_size=5))
    def test_nested_failure(self, status, text, wrappers):
        item = {"status": status, "text": text}
        for key in wrappers:
            item = {key: item, "status": "done"}
        with self.assertRaises(p.AsrProtocolError):
            p._extract_segments_and_text(item)

    @given(st.sampled_from([None, True, -1, float("inf"), float("nan"), "0", 2]))
    def test_bad_segments(self, start):
        with self.assertRaises(p.AsrProtocolError):
            p._extract_segments_and_text({"segments": [{"start": start, "end": 1, "text": "x"}]})

    @small
    @given(st.integers(0, 2), st.sampled_from(["modal", "header", "disabled"]))
    @example(1, "disabled")
    def test_route(self, prefetch, mode):
        with fixture() as f:
            flags = {"modal": ["--url", "https://x.modal.run", "--api-key", "test",
                               "--modal-key", "key", "--modal-secret", "s"],
                     "header": ["--modal-key", "key", "--modal-secret", "s"], "disabled": []}
            f.fail = mode
            self.assertEqual(f.run("--prefetch", str(prefetch), *flags[mode]), 0)
            self.assertEqual(f.calls, [("POST", "tasks")] * (mode == "disabled") + [("POST", "transcribe")])

    @small
    @given(st.integers(0, 2), st.booleans(), st.booleans())
    def test_poll_restart(self, prefetch, stale, changed):
        with fixture() as f:
            f.fail = "GET"
            self.assertNotEqual(f.run("--prefetch", str(prefetch)), 0)
            row = f.row()
            self.assertEqual((row["asr_task_id"], row["asr_phase"]), ("known", "polling"))
            if stale:
                f.sql("UPDATE media_items SET asr_phase='submitting'")
            f.fail = ""
            if changed:
                self.assertNotEqual(f.run("--language", "en"), 0)
                self.assertEqual(len(f.calls), 2)
            self.assertEqual(f.run("--mode", "sync"), 0)
            self.assertEqual(f.calls, [("POST", "tasks"), ("GET", "known"), ("GET", "known"), ("DELETE", "known")])

    @small
    @given(st.integers(0, 2), st.sampled_from(["sync", "async"]))
    def test_unknown(self, prefetch, next_mode):
        with fixture() as f:
            f.fail = "POST"
            self.assertNotEqual(f.run("--prefetch", str(prefetch)), 0)
            f.fail = ""
            self.assertNotEqual(f.run("--mode", next_mode), 0)
            self.assertEqual(len(f.calls), 1)

    @small
    @given(st.integers(1, 3), st.booleans())
    def test_atomic_files(self, cut, prior):
        with fixture() as f:
            paths = p.build_output_paths(f.out, "g", "a.mp4", True)
            if prior:
                p.write_transcript(paths, "old", "old", {"old": 1})
            replace = os.replace
            def crash(src, dst):
                nonlocal cut
                cut -= 1
                if not cut:
                    raise OSError()
                replace(src, dst)
            with patch.object(os, "replace", crash), self.assertRaises(OSError):
                p.write_transcript(paths, "fresh", "fresh", {"fresh": 1})
            for file in paths.values():
                if prior or file.exists():
                    self.assertIn(file.read_text(), ["old\n", "fresh\n", "old", "fresh", '{"old":1}', '{"fresh":1}'])
            self.assertFalse(list(f.txt.parent.glob("*.tmp")))

    @small
    @given(st.sampled_from(["txt", "srt", "json"]), st.booleans())
    @example("json", False)
    def test_recorded_owner(self, ext, overwrite):
        with fixture() as f:
            other = str(f.root/"b.mp4")
            with contextlib.closing(p.StateDB(f.db)) as db:
                db.upsert_videos("other", [("b", "b", other, "b.mp4", 3, 1)])
                with db.conn:
                    db.conn.execute(f"UPDATE media_items SET {ext}_path=? WHERE id=2",
                                    (str(f.txt.with_suffix("."+ext)),))
            flags = ["--group", "g", "--save-json"]
            self.assertNotEqual(f.run(*flags, *(["--overwrite"] if overwrite else [])), 0)
            self.assertFalse(f.calls)
            self.assertNotEqual(f.run("--group", "g", "--apply", command="reconcile"), 0)


class Lifecycle(RuleBasedStateMachine):
    def __init__(self):
        super().__init__()
        self.f = Fixture()
        self.state = "pending"
        self.posts = 0
        self.generation = 1

    @precondition(lambda self: self.state != "active")
    @rule(change=st.booleans())
    def register_and_extract(self, change):
        self.generation += int(change)
        with contextlib.closing(p.StateDB(self.f.db)) as db:
            db.upsert_videos("g", [("a", "a", str(self.f.root/"a.mp4"), "a.mp4", 3, self.generation)])
            if change:
                assert self.f.row()["audio_status"] == "pending"
            db.mark_audio_done(1, preset="copy", audio_path=self.f.audio, duration_sec=200)
        self.state = "pending"

    @rule()
    def restart(self):
        if self.state == "pending":
            self.posts += 1
        assert self.f.run() == 0
        self.state = "done"

    @precondition(lambda self: self.state == "pending")
    @rule()
    def interrupt(self):
        self.f.fail = "GET"
        assert self.f.run() != 0
        self.f.fail = ""
        self.posts += 1
        self.state = "active"

    @precondition(lambda self: self.state == "done")
    @rule()
    def missing(self):
        self.f.txt.unlink()
        assert self.f.run("--apply", command="reconcile") == 0
        self.state = "pending"

    @rule()
    def reset(self):
        assert self.f.run("--stage", "asr", "--status", "running,queued,done,failed", command="reset") == 0
        if self.state != "active":
            self.state = "pending"

    @invariant()
    def consistent(self):
        row = self.f.row()
        assert self.posts == self.f.calls.count(("POST", "tasks"))
        if self.state == "done":
            assert row["asr_status"] == "done" and self.f.txt.read_text() == "fresh\n"
        elif self.state == "active":
            assert row["asr_task_id"] == "known"
        else:
            assert row["asr_status"] == "pending"

    def teardown(self):
        self.f.temp.cleanup()


TestLifecycle = Lifecycle.TestCase
TestLifecycle.settings = settings(max_examples=8, stateful_step_count=8, deadline=None)
