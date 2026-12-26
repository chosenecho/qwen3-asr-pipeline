"""Time a single installed CLI run. Run with -I; keep the trace outside the input."""

import hashlib
import json
import sys
import threading
import time
from pathlib import Path
import psutil

import asr_cli as cli
import asr_media as media
import asr_pipeline as core

clock = time.perf_counter
events = []
process = psutil.Process()
stop = threading.Event()
peak = 0


def rss():
    global peak
    while not stop.is_set():
        peak = max(peak, process.memory_info().rss)
        stop.wait(0.025)


def span(obj, key):
    if not hasattr(obj, key):
        return
    fn = getattr(obj, key)

    def measured(*args, **kwargs):
        tic = clock()
        event = {"name": key, "start": tic - origin}
        try:
            result = fn(*args, **kwargs)
            if key == "__init__":
                span(args[0], "wait")
            elif key == "request":
                event.update(method=args[1], bytes=len(result[1]))
                if args[1] == "POST":
                    event["task"] = json.loads(result[1])["task_id"]
            elif key in ("digest", "submit"):
                path = Path(args[0 if key == "digest" else 1])
                event.update(bytes=path.stat().st_size)
                if key == "digest":
                    event["sha256"] = result
            elif key == "extract":
                event["mode"] = result[1]
            elif key == "_write":
                event["bytes"] = len(args[1])
            elif key == "_read":
                event["bytes"] = len(result)
            return result
        finally:
            event["s"] = clock() - tic
            events.append(event)

    setattr(obj, key, measured)


if __name__ == "__main__":
    report = Path(sys.argv[1])
    for method in ("__init__", "request", "submit", "poll"):
        span(cli.Client, method)
    for method in ("probe", "extract", "frame_clock", "digest"):
        span(media, method)
    for method in ("intact", "write_transcript"):
        span(core, method)
    if hasattr(cli, "delivery"):
        for method in (
            "receive",
            "_register",
            "_convert",
            "_write",
            "_read",
            "_prepare",
            "_publish",
            "_commit",
            "cleanup",
        ):
            span(cli.delivery, method)
    monitor = threading.Thread(target=rss, daemon=True)
    monitor.start()
    io = process.io_counters()
    start_cpu = time.process_time()
    started_unix = time.time()
    origin = clock()
    status = cli.main(sys.argv[2:])
    elapsed = clock() - origin
    stop.set()
    monitor.join()
    info = process.io_counters()
    report.write_text(
        json.dumps(
            dict(
                exit=status,
                started_unix=started_unix,
                elapsed=elapsed,
                cpu=time.process_time() - start_cpu,
                peak=max(peak, getattr(process.memory_info(), "peak_wset", 0)),
                read=info.read_bytes - io.read_bytes,
                written=info.write_bytes - io.write_bytes,
                cli=hashlib.sha256(Path(cli.__file__).read_bytes()).hexdigest(),
                events=events,
            ),
            indent=2,
        )
    )
    sys.exit(status)
