"""Single-command client for the M5 asynchronous transcription API."""

import argparse
import contextlib
import os
import sqlite3
import subprocess
import sys
import threading
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import asr_amd
import asr_media
import asr_pipeline as core
from asr_m5 import Client
from asr_progress import Display


def parser():
    p = argparse.ArgumentParser(
        prog="asr", description="批量转录音视频，重复原命令可继续。"
    )
    p.add_argument("input", help="文件、目录、status、health 或 cancel")
    p.add_argument("task_id", nargs="?", help="cancel 的远程任务 ID")
    p.add_argument("-o", "--output-dir", type=Path, help="独立输出目录")
    endpoint = p.add_mutually_exclusive_group()
    endpoint.add_argument("--endpoint", help="已配置的 M5 端点名，默认 amd")
    endpoint.add_argument("--url", help="M5 服务根地址")
    p.add_argument("--dry-run", action="store_true", help="仅预览，不写入、不联网")
    p.add_argument("--keep-audio", action="store_true", help="保留提取的音频")
    p.add_argument("--overwrite", action="store_true", help="重做已结束的任务")
    p.add_argument(
        "--save-json",
        action="store_true",
        default=True,
        help="保留完整 JSON（默认开启）",
    )
    p.set_defaults(
        mode="async",
        language=None,
        timeout=300,
        poll_interval=2,
        poll_retries=5,
        task_timeout=12 * 3600,
        keep_remote_task=False,
    )
    return p


def last_library():
    return Path.home() / ".qwen3-asr-pipeline" / "last-output"


def read_rows(db_path):
    if not db_path.is_file():
        return []
    # A read-only WAL connection can otherwise create sidecars during preview.
    query = (
        "?mode=ro" if Path(str(db_path) + "-wal").exists() else "?mode=ro&immutable=1"
    )
    with contextlib.closing(
        sqlite3.connect(db_path.as_uri() + query, uri=True)
    ) as conn:
        conn.row_factory = sqlite3.Row
        return list(conn.execute("SELECT * FROM media_items ORDER BY id"))


def status(output):
    if output is None:
        pointer = last_library()
        if not pointer.is_file():
            raise ValueError("没有最近的输出库，可用 asr status -o 目录")
        output = Path(pointer.read_text(encoding="utf8"))
    db_path = output.resolve() / ".asr/state.db"
    if not db_path.is_file():
        raise ValueError(f"找不到任务库 {db_path}")
    print(db_path)
    for row in read_rows(db_path):
        print(
            row["asr_phase"] or row["asr_status"],
            row["video_rel_path"],
            f"{row['progress'] or 0:.0%}" if row["asr_phase"] == "polling" else "",
            row["asr_task_id"] or "",
            row["error"] or "",
        )
    return 0


def scan(source, output):
    base = source if source.is_dir() else source.parent
    if (
        not output.name
        or output == source
        or source.is_relative_to(output)
        or (source.is_dir() and output.is_relative_to(source))
    ):
        raise ValueError("输入与输出必须分开，目录不能互相包含")
    files = (
        [source]
        if source.is_file()
        else sorted(
            path
            for path in source.rglob("*")
            if ".asr"
            not in (name.casefold() for name in path.relative_to(source).parts[:-1])
        )
    )
    records = []
    seen = {}
    for path in files:
        if path.suffix.lower() not in core.MEDIA_EXTENSIONS or not path.is_file():
            continue
        if path.resolve() != path:
            raise ValueError(f"不跟随媒体链接 {path}")
        rel = path.relative_to(base).as_posix()
        key = str(core.slot(output.name, rel)).casefold()
        if key in seen:
            raise ValueError(f"输出重名，请分开处理 {seen[key]} 和 {rel}")
        seen[key] = rel
        st = path.stat()
        records.append(
            (path.stem, path.stem, str(path), rel, st.st_size, st.st_mtime_ns)
        )
    if not records:
        raise ValueError("没有支持的音视频文件")
    return records


def plan(records, rows, output, overwrite):
    owners = {r["slot"].casefold(): r for r in rows}
    for record in records:
        _, _, path, rel, size, mtime = record
        row = owners.get(str(core.slot(output.name, rel)).casefold())
        paths = core.build_output_paths(output.parent, output.name, rel, True)
        core.check_folder(paths["txt"].parent, output)
        if any(
            p.is_symlink() or (p.exists() and not p.is_file()) for p in paths.values()
        ):
            raise ValueError(f"输出路径不安全 {rel}")
        if row and Path(row["video_path"]) != Path(path):
            raise ValueError(f"输出已属于其他来源 {rel}")
        changed = row and row["source_fingerprint"] != f"{size}:{mtime}"
        if (
            row
            and row["asr_phase"] in ("submitting", "submission_unknown")
            and not row["asr_task_id"]
        ):
            action = "提交待核实"
        elif row and (row["asr_task_id"] or row["asr_status"] == "running"):
            action = "请求冲突" if changed or overwrite else "恢复"
        elif overwrite:
            action = "重做"
        elif not row or not row["txt_path"]:
            action = (
                "已有未登记结果" if any(p.exists() for p in paths.values()) else "新增"
            )
        elif changed:
            action = "变更"
        elif row["asr_status"] == "done" and core.intact(paths, row):
            action = "跳过"
        else:
            action = "修复"
        yield action, record


def connect(args, stop):
    ep = core.resolve_asr_endpoint(
        endpoint=args.endpoint
        or (None if args.url else os.getenv("ASR_ENDPOINT") or "amd"),
        url=args.url,
        include_words=True,
    )
    return Client(ep, args, stop)


@contextlib.contextmanager
def session(args, stop):
    name = args.endpoint or os.getenv("ASR_ENDPOINT") or "amd"
    if (
        not args.url
        and name.lower() == "amd"
        and not os.getenv("ASR_AMD_BASE_URL", "").strip()
    ):
        with asr_amd.Managed().session(args, stop) as client:
            yield client
    else:
        client = connect(args, stop)
        with client.http:
            yield client


def prepare(db, row, cache):
    prepared = asr_media.prepare(row, cache)
    if prepared:
        audio, preset, seconds = prepared
        if core.stamp(Path(row["video_path"])) != row["source_fingerprint"]:
            raise ValueError("准备期间源文件发生变化")
        db.mark_audio_done(
            row["id"], preset=preset, audio_path=audio, duration_sec=seconds
        )
        with db.lock:
            row = db.conn.execute(
                "SELECT * FROM media_items WHERE id=?", (row["id"],)
            ).fetchone()
    return row


def run_jobs(db, args, output, cache, pending, stop, failures):
    # Only the main thread communicates with M5. Keep one future ahead at most.
    done = 0
    display = Display(len(pending))
    slots = threading.Semaphore(1)
    with (
        session(args, stop) as client,
        ThreadPoolExecutor(max_workers=1) as pool,
        display.bars,
    ):
        client.report = display
        client.health()
        rows = {r["video_path"]: r for r in db.all_items()}
        pending.sort(key=lambda record: not rows[record[2]]["asr_task_id"])

        def start(record):
            return pool.submit(prepare, db, rows[record[2]], cache)

        future = start(pending[0])
        for i, record in enumerate(pending):
            if stop.is_set():
                break
            display.begin(record[3])
            current = future
            try:
                row = current.result()
                if core.stamp(Path(row["video_path"])) != row["source_fingerprint"]:
                    raise ValueError("扫描后源文件有变化，请重新运行")
            except (
                ValueError,
                RuntimeError,
                OSError,
                subprocess.SubprocessError,
            ) as exc:
                failures.append((record[3], f"准备失败 {exc}"))
                db.update(rows[record[2]]["id"], error=str(exc))
                display.end(False)
                row = None
            if i + 1 < len(pending):
                future = start(pending[i + 1])
            if row is None:
                continue
            display.ready(row["duration_sec"], bool(row["asr_task_id"]))
            try:
                if core.transcribe(db, client, row, output.parent, slots, m5=True):
                    done += 1
                display.end(True)
                if not args.keep_audio:
                    with db.lock:
                        saved = db.conn.execute(
                            "SELECT asr_status FROM media_items WHERE id=?",
                            (row["id"],),
                        ).fetchone()
                    audio = asr_media.cached_path(row, cache)
                    if saved[0] == "done" and audio:
                        audio.unlink()
            except (ValueError, RuntimeError, OSError) as exc:
                with db.lock:
                    saved = db.conn.execute(
                        "SELECT asr_phase, asr_task_id, asr_status FROM media_items WHERE id=?",
                        (row["id"],),
                    ).fetchone()
                if saved["asr_phase"] in ("submitting", "submission_unknown"):
                    label = "提交待核实，请勿重提"
                    stop.set()
                elif saved["asr_task_id"]:
                    label = f"保留任务 {saved['asr_task_id']}，重复原命令可恢复"
                    if isinstance(exc, core.AsrHttpError) and exc.status == 404:
                        label = f"远程任务 {saved['asr_task_id']} 不存在，请核实端点和任务记录"
                    elif isinstance(exc, (core.AsrProtocolError, ValueError)):
                        label = f"任务 {saved['asr_task_id']} 待核实，已保留 ID"
                elif saved["asr_status"] == "done":
                    label = "结果已保存，清理失败"
                elif isinstance(exc, ConnectionRefusedError):
                    label = "未连接，可重试"
                else:
                    label = "文件失败"
                if saved["asr_status"] != "done":
                    display.end(False)
                message = f"{label} {exc or type(exc).__name__}"
                failures.append((record[3], message))
                db.update(row["id"], error=message)
    display.summary()
    return done, len(pending) - display.finished


def execute(args, records, output, db_path):
    state = db_path.parent
    cache = state / "audio"
    core.check_folder(cache, output)
    if db_path.is_symlink():
        raise ValueError("任务库不能是链接")
    with (
        core.stage_lock(db_path, "run"),
        contextlib.closing(core.StateDB(db_path)) as db,
    ):
        jobs = list(plan(records, db.all_items(), output, args.overwrite))
        blocked = {"请求冲突", "提交待核实", "已有未登记结果"}
        db.upsert_videos(
            output.name, [r for action, r in jobs if action not in blocked]
        )
        pointer = last_library()
        pointer.parent.mkdir(exist_ok=True)
        pointer.write_text(str(output), encoding="utf8")
        stop = threading.Event()
        pending = []
        failures = []
        remaining = done = skipped = 0
        for action, record in jobs:
            print(action, record[3], flush=True)
            if action == "跳过":
                skipped += 1
            elif action in blocked:
                failures.append((record[3], action))
            else:
                pending.append(record)
        if pending:
            done, remaining = run_jobs(db, args, output, cache, pending, stop, failures)
        for name, reason in failures:
            print(f"{name}  {reason}", file=sys.stderr)
        print(
            f"完成 {done}，跳过 {skipped}，失败或待核实 {len(failures)}，未处理 {remaining}"
        )
        return 2 if failures or stop.is_set() else 0


def main(argv=None):
    if os.name == "nt":
        for stream in (sys.stdout, sys.stderr):
            if not stream.isatty() and hasattr(stream, "reconfigure"):
                stream.reconfigure(encoding="utf-8")
    args = parser().parse_args(argv)
    try:
        if (args.input == "cancel") != bool(args.task_id):
            raise ValueError("用法 asr cancel TASK_ID [--endpoint NAME]")
        if args.input in ("cancel", "health"):
            if args.dry_run or args.overwrite or args.output_dir:
                raise ValueError("该命令仅接受端点参数")
            with session(args, threading.Event()) as client:
                if args.input == "health":
                    health = client.health()
                    print(
                        health.get("model", "M5"),
                        "忙碌" if health.get("busy") else "就绪",
                    )
                else:
                    print(args.task_id, client.cancel(args.task_id))
            return 0
        if args.input == "status":
            return status(args.output_dir)
        source = Path(args.input).expanduser().resolve(strict=True)
        name = source.name if source.is_dir() else source.stem
        output = (
            (args.output_dir or source.parent / (name + "_transcripts"))
            .expanduser()
            .resolve()
        )
        records = scan(source, output)
        db_path = output / ".asr/state.db"
        print(f"输出 {output}，共 {len(records)} 个文件")
        if args.dry_run:
            for action, record in plan(
                records, read_rows(db_path), output, args.overwrite
            ):
                print(action, record[3])
            return 0
        return execute(args, records, output, db_path)
    except KeyboardInterrupt:
        print("已中断，重复原命令继续", file=sys.stderr)
        return 130
    except (ValueError, RuntimeError, OSError, sqlite3.Error) as exc:
        print(exc, file=sys.stderr)
        return 1


if __name__ == "__main__":
    sys.exit(main())
