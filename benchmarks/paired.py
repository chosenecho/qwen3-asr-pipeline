"""Interleave versions to isolate short-request jitter. Times in milliseconds."""
import contextlib
import importlib.util
import json
import statistics
import subprocess
import sys
import tempfile
import time
from pathlib import Path

sys.path[:0] = [str(Path.cwd()), str(Path("tests").resolve())]
import test_properties as tests


def time_calls(module, name, key):
    original = getattr(module, name)
    def timed(*args, **kwargs):
        start = time.perf_counter()
        try:
            return original(*args, **kwargs)
        finally:
            elapsed[key] += (time.perf_counter() - start)*1000
    setattr(module, name, timed)


with tempfile.TemporaryDirectory() as tmp, contextlib.ExitStack() as cleanup:
    source = Path(tmp)/"old.py"
    source.write_bytes(subprocess.check_output(["git", "show", "ab4f8aa:asr_pipeline.py"]))
    spec = importlib.util.spec_from_file_location("baseline", source)
    old = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = old
    spec.loader.exec_module(old)
    versions = {"after": tests.p, "before": old}
    libraries = {}
    for name, mod in versions.items():
        tests.p = mod
        libraries[name] = cleanup.enter_context(tests.fixture())
        time_calls(mod.StateDB, "__init__", "open")
        time_calls(mod.StateDB, "close", "close")
        time_calls(mod, "write_transcript", "write")
    for case in ("sync", "fallback", "resume"):
        samples = {k: [] for k in versions}
        for i in range(12):
            for name in (versions if i%2 else reversed(versions)):
                tests.p = versions[name]
                f = libraries[name]
                f.calls.clear()
                f.txt.unlink(missing_ok=True)
                f.txt.with_suffix(".srt").unlink(missing_ok=True)
                f.fail = {"sync":"", "fallback":"disabled", "resume":"GET"}[case]
                opts = ["--mode", "sync" if case == "sync" else "async", "--prefetch", "0"]
                elapsed = dict(open=0, close=0, write=0)
                start = time.perf_counter()
                rc = f.run("--overwrite", *opts)
                if case == "resume":
                    assert rc != 0
                    f.fail = ""
                    rc = f.run(*opts)
                elapsed["total"] = (time.perf_counter()-start)*1000
                assert rc == 0 and f.txt.read_text().strip() == "fresh"
                assert len(f.calls) == {"sync":1, "fallback":2, "resume":4}[case]
                if i >= 2:
                    samples[name].append({k:round(v, 3) for k,v in elapsed.items()})
        for name, rows in samples.items():
            medians = {k: statistics.median(r[k] for r in rows) for k in rows[0]}
            print(json.dumps(dict(case=case, version=name, medians=medians, samples=rows)), flush=True)
