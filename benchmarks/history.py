"""Offline witnesses. Run with the dev environment from the repository root."""
import contextlib
import importlib.util
import io
import json
import sqlite3
import subprocess
import sys
import tempfile
from pathlib import Path
from unittest.mock import patch

sys.path.insert(0, str(Path("tests").resolve()))
sys.path.insert(0, str(Path.cwd()))
import test_properties as tests
import asr_pipeline as current


def version(root, ref):
    if ref == "v2":
        return current
    file = root / (ref+".py")
    file.write_bytes(subprocess.check_output(["git", "show", ref+":asr_pipeline.py"]))
    spec = importlib.util.spec_from_file_location("historical_"+ref, file)
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    return module


def rejects(p, data):
    try:
        p._extract_segments_and_text(data)
    except ValueError:
        return True
    except RuntimeError as e:
        if type(e).__name__ != "AsrProtocolError":
            raise
        return True
    return False


def phase(p):
    with tests.fixture() as f:
        if p is current:
            f.fail = "GET"
            assert f.run() != 0
        else:
            with contextlib.closing(p.StateDB(f.db)) as db:
                db.mark_asr_started(1, mode="async", server_url="http://fixture.local")
                db.update_asr_progress(1, status="queued", task_id="known")
        r = f.row()
        return (r["asr_task_id"], r["asr_phase"]) == ("known", "polling")


def changed_input(p, action):
    with tests.fixture() as f, contextlib.closing(p.StateDB(f.db)) as db:
        with db.conn:
            db.conn.execute("UPDATE media_items SET asr_status='done'")
        if action == "source":
            db.upsert_videos("g", [("a", "a", str(f.root/"a.mp4"), "a.mp4", 7, 11)])
        elif action == "audio":
            db.mark_audio_done(1, preset="copy", audio_path=f.audio, audio_format="m4a",
                               audio_size_bytes=3, duration_sec=1)
        elif p is current:
            assert f.run("--stage", "audio", "--status", "done", command="reset") == 0
        else:
            db.reset_items("audio", ["done"])
        return f.row()["asr_status"] == "pending"


def local_recovery(p):
    with tests.fixture() as f:
        target = (p, "finish") if p is current else (p.StateDB, "mark_asr_done")
        with patch.object(*target, side_effect=sqlite3.OperationalError("interrupted")):
            assert f.run("--mode", "sync") != 0
        assert f.txt.read_text().strip() == "fresh"
        f.calls.clear()
        assert f.run("--mode", "sync") == 0
        return not f.calls


def owner(p, ext):
    with tests.fixture() as f:
        with contextlib.closing(p.StateDB(f.db)) as db:
            db.upsert_videos("other", [("b", "b", str(f.root/"b.mp4"), "b.mp4", 3, 1)])
            with db.conn:
                db.conn.execute(f"UPDATE media_items SET {ext}_path=? WHERE id=2",
                                (str(f.txt.with_suffix("."+ext)),))
        if ext == "json":
            return f.run("--apply", "--group", "g", command="reconcile") != 0
        return f.run("--group", "g", "--overwrite") != 0 and not f.calls


def failed_replace(p):
    with tests.fixture() as f:
        assert f.run("--mode", "sync") == 0
        f.fail = "GET"
        assert f.run("--overwrite", "--mode", "async") != 0
        f.calls.clear()
        f.fail = ""
        assert f.run() == 0
        return f.calls == [("GET", "known"), ("DELETE", "known")]


def fallback(p):
    with tests.fixture() as f:
        f.fail = "disabled"
        return f.run("--prefetch", "1") == 0 and f.calls[-1][1] == "transcribe"


def routing(p, case):
    with tests.fixture() as f:
        def run(*flags):
            opts = ["--db", str(f.db), "transcribe", "--prefetch", "0", "--output-dir", str(f.out),
                    "--url", "http://fixture.local", *flags]
            a = p.build_parser().parse_args(opts)
            with (patch.object(p, "_http_request", f.http), contextlib.redirect_stdout(io.StringIO()),
                  contextlib.redirect_stderr(io.StringIO())):
                return a.func(a)
        if case == "modal":
            run("--url", "https://x.modal.run", "--api-key", "test", "--modal-key", "k", "--modal-secret", "s")
            assert f.calls
            return f.calls == [("POST", "transcribe")]
        if case == "unknown":
            f.fail = "POST"
            run()
            assert f.calls == [("POST", "tasks")]
            f.fail = ""
            run()
            return len(f.calls) == 1
        if case == "request":
            assert run("--mode", "sync") == 0 and f.txt.exists()
            f.calls.clear()
            run("--mode", "sync", "--language", "en")
            return f.calls == [("POST", "transcribe")]
        if case == "subtitle":
            run()
            assert f.calls[:2] == [("POST", "tasks"), ("GET", "known")]
            return all("subtitle" not in route for _, route in f.calls)
        raise AssertionError(case)


def stem(p):
    return p.build_output_paths(Path("out"), "g", "a.2 [BV100000_p1]")["txt"].name == "a.2 [BV100000_p1].txt"


checks = [
    ("invalid-time", "60b2d4a", lambda p: rejects(p, {"segments":[{"start":-1, "end":1, "text":"x"}]})),
    ("missing-result", "60b2d4a", lambda p: rejects(p, {})),
    ("changed-video", "60b2d4a", lambda p: changed_input(p, "source")),
    ("re-extract", "60b2d4a", lambda p: changed_input(p, "audio")),
    ("audio-reset", "60b2d4a", lambda p: changed_input(p, "reset")),
    ("id-phase", "f0cffba", phase),
    ("failed-text", "b3a1ec8", lambda p: rejects(p, {"status":"failed", "text":"x"})),
    ("local-recovery", "b3a1ec8", local_recovery),
    ("recorded-owner", "e976268", lambda p: owner(p, "txt")),
    ("stem", "6107e99", stem),
    ("json-owner", "ab4f8aa", lambda p: owner(p, "json")),
    ("prefetch-fallback", "ab4f8aa", fallback),
    ("overwrite-restart", "ab4f8aa", failed_replace),
    ("unknown", "60b2d4a", lambda p: routing(p, "unknown")),
    ("request", "60b2d4a", lambda p: routing(p, "request")),
    ("modal", "60b2d4a", lambda p: routing(p, "modal")),
    ("subtitle", "60b2d4a", lambda p: routing(p, "subtitle")),
]

with tempfile.TemporaryDirectory() as root:
    for name, previous, check in checks:
        results = {}
        for ref in (previous, "v2"):
            tests.p = version(Path(root), ref)
            results[ref] = check(tests.p)
        print(json.dumps({"property": name, "holds": results}), flush=True)
        assert results == {previous: False, "v2": True}
