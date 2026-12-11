"""Compare one write-time ownership check on a 1,000-item library."""
import contextlib
import importlib.util
import json
import statistics
import subprocess
import sys
import tempfile
import time
from pathlib import Path

sys.path.insert(0, str(Path.cwd()))
import asr_pipeline as pipeline


def sample(label, check):
    readings = []
    for _ in range(6):
        t = time.perf_counter_ns()
        valid = check()
        readings.append((time.perf_counter_ns() - t) / 1e6)
        assert valid
    print(json.dumps(dict(check=label, warm_ms=readings[0], samples_ms=readings[1:],
                          median_ms=statistics.median(readings[1:]))), flush=True)


with tempfile.TemporaryDirectory() as tmp:
    root = Path(tmp).resolve()
    source = root/"old.py"
    source.write_bytes(subprocess.check_output(["git", "show", "ab4f8aa:asr_pipeline.py"]))
    spec = importlib.util.spec_from_file_location("old", source)
    old = importlib.util.module_from_spec(spec)
    sys.modules["old"] = old
    spec.loader.exec_module(old)
    records = [(str(i), str(i), str(root/f"{i}.mp4"), f"{i}.mp4", 1, 1) for i in range(1000)]
    with contextlib.closing(old.StateDB(root/"old.db")) as db:
        db.upsert_videos("g", records)
        sample("full", lambda: 1 not in old.transcript_output_conflicts(db.all_items(), root))
        def snapshot():
            return {row["id"]: old.build_output_paths(root, "g", row["video_rel_path"])["txt"].resolve()
                    for row in db.all_items()}
        index = snapshot()
        sample("snapshot-build", lambda: len(snapshot()) == 1000)
        owners = {v: k for k, v in index.items()}
        sample("snapshot-lookup", lambda: owners[(root/"g/0.txt").resolve()] == 1)
        db.upsert_videos("g", [("other", "other", str(root/"0.mkv"), "0.mkv", 1, 1)])
        assert owners[(root/"g/0.txt").resolve()] == 1
        assert 1 in old.transcript_output_conflicts(db.all_items(), root)
    with contextlib.closing(pipeline.StateDB(root/"new.db")) as db:
        db.upsert_videos("g", records)
        item = db.all_items("g")[0]
        sample("indexed", lambda: db.paths(item, root, False)["txt"] == root/"g/0.txt")
        for sql in ("SELECT * FROM media_items WHERE source_group='g' ORDER BY id",
                    "SELECT id FROM media_items WHERE (txt_path='a' OR srt_path='b' OR json_path='c') AND id<>1 LIMIT 1"):
            plan = [r[3] for r in db.conn.execute("EXPLAIN QUERY PLAN " + sql)]
            assert all("SCAN media_items" not in step for step in plan)
            print(json.dumps(dict(sql=sql, plan=plan)))
