"""Secondary workloads, invoked via run.py --sizes --extra."""
import contextlib
import io
import json
import sqlite3
import subprocess
import sys
import tempfile
import time
from pathlib import Path
from unittest.mock import patch


def extras(p, file, args, run, seed, measure, counts, url, state_sizes):
    def cold():
        subprocess.run([sys.executable, str(file), "--help"], check=True, stdout=subprocess.DEVNULL)
    measure("cold", cold)
    payload = {"segments": [{"start": i, "end": i+1, "text": "hello"} for i in range(10000)]}
    def parse():
        text, rows = p._extract_segments_and_text(payload)
        assert len(rows) == 10000 and p._build_srt(rows, text).count("-->") == 10000
    measure("parse", parse, memory=True)
    def endpoints():
        for _ in range(1000):
            assert p.resolve_asr_endpoint(url=url).base_url == url
    measure("endpoint", endpoints, memory=True)
    with tempfile.TemporaryDirectory() as temp:
        root = Path(temp).resolve()
        seed(root, 1)
        for mode in ("sync", "async", "prefetch", "fallback", "resume"):
            def protocol():
                for ext in ('txt', 'srt'):
                    (root/f'out/0/0.{ext}').unlink(missing_ok=True)
                calls = []
                def http(method, target, **kw):
                    calls.append(method)
                    time.sleep(.002)
                    if target.endswith("/tasks"):
                        if mode == "fallback":
                            raise p.AsrHttpError(503, "ASYNC_TASKS_DISABLED")
                        return 202, b'{"task_id":"t"}', ""
                    if mode == "resume" and len(calls) == 2:
                        raise TimeoutError()
                    return 200, b'{"status":"completed","text":"x"}', ""
                p._http_request = http
                a = args(root, "transcribe", "--url", url, "--mode", "sync" if mode == "sync" else "async",
                         "--output-dir", root/"out", "--overwrite", "--poll-retries", 0,
                         "--prefetch", int(mode == "prefetch"))
                if mode == "resume":
                    assert a.func(a) != 0
                    a.overwrite = False
                run(a)
                counts["requests"] += len(calls)
                expected = {"sync": ["POST"], "fallback": ["POST", "POST"],
                            "resume": ["POST", "GET", "GET", "DELETE"]}
                assert calls == expected.get(mode, ["POST", "GET", "DELETE"]), calls
                assert (root/"out/0/0.txt").read_text() == "x\n"
            measure(mode, protocol)
    with tempfile.TemporaryDirectory() as temp:
        root = Path(temp).resolve()
        subprocess.run(["ffmpeg", "-loglevel", "error", "-f", "lavfi", "-i", "sine=duration=1",
                        "-c:a", "aac", str(root/"clip.mp4")], check=True)
        a = args(root, "extract", root/"clip.mp4", "--group", "g", "--audio-dir", root/"audio")
        real = subprocess.run
        def timed(cmd, *pos, **kw):
            start = time.perf_counter()
            result = real(cmd, *pos, **kw)
            counts[cmd[0]] += 1
            counts[cmd[0]+"_ms"] += round((time.perf_counter()-start)*1000, 2)
            return result
        with patch.object(subprocess, "run", timed):
            for a.overwrite in (True, False):
                def verify_media():
                    assert counts["ffmpeg"] == int(a.overwrite)
                    assert (root/"audio/g/clip.mp3").stat().st_size > 0
                measure("extract" if a.overwrite else "repeat", lambda: run(a), verify=verify_media)
    for n in state_sizes:
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp).resolve()
            seed(root, n, 10)
            with contextlib.closing(sqlite3.connect(root/"db")) as c:
                for group in ([], ["--group", "0"]):
                    for name, flags in [("status", ["--json"]), ("list", ["--json"]),
                                        ("reset", ["--stage", "asr", "--status", "failed"]),
                                        ("reconcile", ["--output-dir", root/"out", "--apply"])]:
                        a = args(root, name, *group, *flags)
                        def setup():
                            if name in ("reset", "reconcile"):
                                with c:
                                    c.execute("UPDATE media_items SET asr_status='failed',audio_status='done'")
                                if name == "reconcile":
                                    (root/"a.mp3").unlink(missing_ok=True)
                        def verify():
                            if name in ("status", "list"):
                                with contextlib.redirect_stdout(io.StringIO()) as output:
                                    run(a)
                                result = json.loads(output.getvalue())
                                expected = n//10 if group else n
                                if name == "status":
                                    assert sum(r["total"] for r in result["groups"]) == expected
                                else:
                                    assert len({r["id"] for r in result}) == min(50, expected)
                                    assert not group or all(r["source_group"] == "0" for r in result)
                            if name in ("reset", "reconcile"):
                                field = "asr_status" if name == "reset" else "audio_status"
                                count = c.execute(f"SELECT count(*) FROM media_items WHERE {field}='pending'").fetchone()[0]
                                assert count == (n//10 if group else n), count
                        measure(f"{name}/{n}/{'group' if group else 'all'}",
                                lambda: run(a), setup, verify, memory=True)
