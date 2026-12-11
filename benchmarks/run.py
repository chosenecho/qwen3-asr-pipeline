"""Run from repository root. Each process loads only one revision."""
import argparse
import ast
import contextlib
import importlib.util
import io
import hashlib
import json
import os
import platform
import sqlite3
import statistics
import subprocess
import sys
import tempfile
import time
import tokenize
import tracemalloc
from collections import Counter
from pathlib import Path

cli = argparse.ArgumentParser()
cli.add_argument("version", choices=["before", "after"])
cli.add_argument("--sizes", type=int, nargs="*", default=[100, 1000, 10000])
cli.add_argument("--workers", type=int, nargs="+", default=[1, 8])
cli.add_argument("--rounds", type=int, default=5)
cli.add_argument("--budget", type=float, default=15)
cli.add_argument("--extra", action="store_true")
cli.add_argument("--state-sizes", nargs="*", type=int, default=[1000, 10000, 100000])
cli.add_argument("--focus", action="store_true", help="reconcile one group of a thousand")
cli.add_argument("--log", type=Path)
opt = cli.parse_args()
old = opt.version == "before"
base = Path("asr_pipeline.py")
source = subprocess.check_output(["git", "show", "ab4f8aa:asr_pipeline.py"]) if old else base.read_bytes()
for key in list(os.environ):
    if key.startswith("ASR_"):
        del os.environ[key]
URL = "http://fixture.local"
clock = time.perf_counter


def report(**row):
    line = json.dumps(row, ensure_ascii=False)
    print(line, flush=True)
    if opt.log:
        with opt.log.open("a", encoding="utf8") as f:
            print(line, file=f)


def metrics(data):
    tree = ast.parse(data)
    docs = {i for n in ast.walk(tree) if isinstance(n, ast.Expr) and isinstance(n.value, ast.Constant)
            and isinstance(n.value.value, str) for i in range(n.lineno, n.end_lineno + 1)}
    lines = {i for t in tokenize.tokenize(io.BytesIO(data).readline)
             if t.type in (1, 2, 3, 54) for i in range(t.start[0], t.end[0] + 1)}
    branches = (ast.If, ast.For, ast.While, ast.ExceptHandler, ast.IfExp, ast.comprehension)
    def depth(n):
        return int(isinstance(n, branches)) + max(map(depth, ast.iter_child_nodes(n)), default=0)
    longest = max((n.end_lineno - n.lineno + 1, n.name) for n in ast.walk(tree) if isinstance(n, ast.FunctionDef))
    return dict(sloc=len(lines - docs), branches=sum(isinstance(n, branches) for n in ast.walk(tree)),
                nesting=depth(tree), longest=longest)


class Budget(BaseException):
    pass


def measure(name, action, setup=lambda: None, verify=lambda: None, memory=False):
    samples = []
    for i in range(opt.rounds + 1):
        setup()
        counts.clear()
        if memory and i == 0:
            tracemalloc.start()
        start = clock()
        global deadline
        deadline = start + opt.budget
        try:
            with contextlib.redirect_stdout(io.StringIO()):
                action()
        except Budget:
            if tracemalloc.is_tracing():
                tracemalloc.stop()
            report(case=name, timeout_s=round(clock()-start, 4), partial=dict(counts))
            return
        finally:
            deadline = float("inf")
        elapsed = clock()-start
        if memory and i == 0:
            peak = tracemalloc.get_traced_memory()[1]
            tracemalloc.stop()
        counters = counts.copy()
        verify()
        if elapsed > opt.budget:
            report(case=name, over_budget_s=elapsed, counts=counters)
            return
        if i == 0:
            warm = elapsed
        else:
            samples.append(round(elapsed, 6))
    report(case=name, warm=round(warm, 6), seconds=samples, median=statistics.median(samples),
           bounds=[min(samples), max(samples)], counts=counters, peak_python_bytes=peak if memory else None)


counts = Counter()
deadline = float("inf")


def instrument():
    original = p.StateDB.__init__
    def init(self, *args, **kw):
        original(self, *args, **kw)
        def trace(sql):
            counts[sql.lstrip().split()[0].upper()] += 1
        self.conn.set_trace_callback(trace)
    p.StateDB.__init__ = init
    scan = p.StateDB.all_items
    def all_items(self, *args, **kw):
        if clock() > deadline:
            raise Budget()
        rows = scan(self, *args, **kw)
        counts["bulk_reads"] += 1
        counts["bulk_rows"] += len(rows)
        return rows
    p.StateDB.all_items = all_items
    stat = Path.stat
    def counted(self, *args, **kw):
        if clock() > deadline:
            raise Budget()
        counts["stat"] += 1
        return stat(self, *args, **kw)
    Path.stat = counted


def args(root, command, *opts):
    return p.build_parser().parse_args(["--db", str(root/"db"), command, *map(str, opts)])


def run(a):
    rc = a.func(a)
    assert rc == 0, rc


def seed(root, n, groups=1):
    db = p.StateDB(root/"db")
    audio = root/"a.mp3"
    audio.write_bytes(b"audio")
    for g in range(groups):
        db.upsert_videos(str(g), [(str(i), str(i), str(root/f"{i}.mp4"), f"{i}.mp4", 5, 1)
                                 for i in range(g, n, groups)])
    with db.conn:
        db.conn.execute("UPDATE media_items SET audio_status='done', audio_path=?,duration_sec=1", (str(audio),))
    db.close()


def batch(root, n, workers):
    extra = max(1, n//100)
    seed(root, n+extra)
    out = root/"out"
    group = out/"0"
    group.mkdir(parents=True)
    a = args(root, "transcribe", "--url", URL, "--output-dir", out, "--mode", "sync",
             "--concurrency", workers, "--prefetch", 0)
    def http(method, url, **kw):
        assert method == "POST" and url.endswith("/transcribe")
        counts["post"] += 1
        return 200, b'{"text":"x"}', "application/json"
    p._http_request = http
    with contextlib.closing(sqlite3.connect(root/"db")) as c:
        def reset(k):
            with c:
                c.execute("UPDATE media_items SET audio_status='pending' WHERE id>?", (n,))
                if k == extra:
                    c.execute("UPDATE media_items SET audio_status='done',asr_status='pending',asr_fingerprint=NULL WHERE id>?", (n,))
            for i in range(n if k == extra else 0, n+extra if k == extra else k):
                for suffix in ("txt", "srt"):
                    (group/f"{i}.{suffix}").unlink(missing_ok=True)
        def verify(k):
            total = n + (extra if k == extra else 0)
            assert counts["post"] == k, counts
            rows = c.execute("SELECT video_id,txt_path,srt_path FROM media_items WHERE asr_status='done' AND audio_status='done'").fetchall()
            assert len(rows) == total
            for vid, txt, srt in rows:
                assert Path(txt) == group/f"{vid}.txt" and Path(srt) == group/f"{vid}.srt"
                assert Path(txt).read_text() == "x\n" and Path(srt).read_text() == "1\n00:00:00,000 --> 00:00:05,000\nx\n"
        def full():
            reset(n)
            with c:
                c.execute("UPDATE media_items SET asr_status='pending',asr_fingerprint=NULL,txt_path=NULL,srt_path=NULL")
        tag = f"{n}/{workers}"
        measure("write/"+tag, lambda: run(a), full, lambda: verify(n))
        if c.execute("SELECT count(*) FROM media_items WHERE asr_status='done'").fetchone()[0] != n:
            # A timed out. Build the same completed B fixture outside timed work.
            ep = p.resolve_asr_endpoint(url=URL)
            c.row_factory = sqlite3.Row
            with c:
                for row in c.execute("SELECT * FROM media_items WHERE id<=?", (n,)).fetchall():
                    i = row["video_id"]
                    txt, srt = group/f"{i}.txt", group/f"{i}.srt"
                    txt.write_text("x\n")
                    srt.write_text("1\n00:00:00,000 --> 00:00:05,000\nx\n")
                    fp = p.request_fingerprint(row, Path(row["audio_path"]), ep, a)
                    c.execute("UPDATE media_items SET asr_status='done',txt_path=?,srt_path=?,asr_fingerprint=? WHERE id=?",
                              (str(txt), str(srt), fp, row["id"]))
            if not old:
                digests = json.dumps({k: hashlib.sha256(v.read_bytes()).hexdigest() for k,v in {"txt": txt, "srt": srt}.items()})
                with c:
                    c.execute("UPDATE media_items SET digests=? WHERE id<=?", (digests,n))
        measure("skip/"+tag, lambda: run(a), lambda: reset(0), lambda: verify(0))
        measure("increment/"+tag, lambda: run(a), lambda: reset(extra), lambda: verify(extra))


with tempfile.TemporaryDirectory() as tmp:
    file = Path(tmp)/"asr_pipeline.py"
    file.write_bytes(source)
    spec = importlib.util.spec_from_file_location("pipeline_bench", file)
    p = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = p
    spec.loader.exec_module(p)
    report(version=opt.version, python=sys.version, os=platform.platform(), sqlite=sqlite3.sqlite_version,
           config=vars(opt) | {"log": str(opt.log)}, **metrics(source))
    instrument()
    for n in opt.sizes:
        for workers in opt.workers:
            with tempfile.TemporaryDirectory() as folder:
                batch(Path(folder).resolve(), n, workers)
    if opt.focus:
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder).resolve()
            seed(root, 1000, 1000)
            (root/"a.mp3").unlink()
            command = args(root, "reconcile", "--apply", "--group", 0, "--output-dir", root/"out")
            with contextlib.closing(sqlite3.connect(root/"db")) as c:
                def setup():
                    with c:
                        c.execute("UPDATE media_items SET audio_status='done' WHERE id=1")
                def verify():
                    assert c.execute("SELECT id FROM media_items WHERE audio_status='pending'").fetchall() == [(1,)]
                measure("repair-one/1000", lambda: run(command), setup, verify)
    if opt.extra:
        from workloads import extras
        extras(p, file, args, run, seed, measure, counts, URL, opt.state_sizes)


