"""Single-command client for the M5 asynchronous transcription API."""

import argparse
import contextlib
import json
import os
import sqlite3
import subprocess
import sys
import threading
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import asr_amd
import asr_delivery as delivery
import asr_media
import asr_pipeline as core
from asr_m5 import Client
from asr_progress import Display


def parser():
    p = argparse.ArgumentParser(
        prog="asr", description="批量转录音视频，重复原命令可继续。"
    )
    p.add_argument(
        "input", help="文件、目录、status、health、cancel、cleanup 或 migrate"
    )
    p.add_argument(
        "task_id", nargs="?", help="cancel 的远程任务 ID 或 migrate 的旧库路径"
    )
    p.add_argument("-o", "--output-dir", type=Path, help="独立输出目录")
    endpoint = p.add_mutually_exclusive_group()
    endpoint.add_argument("--endpoint", help="已配置的 M5 端点名，默认 amd")
    endpoint.add_argument("--url", help="M5 服务根地址")
    p.add_argument("--dry-run", action="store_true", help="仅预览，不写入、不联网")
    p.add_argument(
        "--offline", action="store_true", help="仅从本地恢复或修复，不连接服务器"
    )
    p.add_argument("--evidence", type=Path, help="历史迁移的已核实媒体证据 JSON")
    p.add_argument("--archive-dir", type=Path, help="历史迁移的原始三件套根目录")
    p.add_argument("--keep-audio", action="store_true", help="保留提取的音频")
    p.add_argument("--overwrite", action="store_true", help="重做已结束的任务")
    p.add_argument(
        "--verify-source",
        action="store_true",
        help="完整核验已登记的原件 SHA-256，摘要缺失或不符时保留旧记录",
    )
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
    with contextlib.closing(core.read_database(db_path)) as conn:
        core.validate_schema(conn)
        conn.row_factory = sqlite3.Row
        return list(conn.execute("SELECT * FROM media_items ORDER BY id"))


def gap_notice(row):
    if row["asr_status"] != "done" or dict(row).get("transcript_version") != "2.0.0":
        return ""
    summary = json.loads(row["receipt"] or "{}").get("summary", {})
    count = summary.get("gaps")
    if type(count) is not int or count <= 0 or summary.get("version") != "2.0.0":
        raise ValueError("缺少有效的降级交付记录")
    return f"部分时间戳不可用，降级 {count} 片，SRT 跳过 {count} 条"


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
            gap_notice(row),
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
            (
                path.stem,
                path.stem,
                str(path),
                rel,
                st.st_size,
                st.st_mtime_ns,
                core.scan_version(st),
            )
        )
    if not records:
        raise ValueError("没有支持的音视频文件")
    return records


def plan(records, rows, output, overwrite, verify_source=False):
    owners = {r["slot"].casefold(): r for r in rows}
    for record in records:
        _, _, path, rel, size, mtime, version = record
        row = owners.get(str(core.slot(output.name, rel)).casefold())
        paths = core.build_output_paths(output.parent, output.name, rel, True)
        core.check_folder(paths["txt"].parent, output)
        if any(
            p.is_symlink()
            or (p.exists() and (not p.is_file() or p.stat().st_nlink != 1))
            for p in paths.values()
        ):
            raise ValueError(f"输出路径不安全 {rel}")
        if row and Path(row["video_path"]) != Path(path):
            raise ValueError(f"输出已属于其他来源 {rel}")
        changed = row and row["source_fingerprint"] != f"{size}:{mtime}"
        metadata = dict(row) if row else {}
        if metadata.get("source_version"):
            changed = changed or version != row["source_version"].rsplit(":", 1)[0]
        if verify_source and row and (row["txt_path"] or row["asr_task_id"]):
            expected = metadata.get("source_sha256")
            if not expected:
                yield "缺少原件摘要", record
                continue
            source = Path(path)
            if asr_media.digest(source, core.file_version(source)) != expected:
                yield "原件摘要不符", record
                continue
        if (
            row
            and row["asr_phase"] in ("submitting", "submission_unknown")
            and not row["asr_task_id"]
        ):
            action = "提交待核实"
        elif row and (
            row["asr_phase"] == "upload_conflict"
            or (
                (
                    metadata.get("writing")
                    or row["asr_phase"] in ("receiving", "received")
                )
                and not metadata.get("receipt")
            )
        ):
            action = "请求冲突"
        elif row and metadata.get("receipt") and row["asr_status"] == "running":
            action = "请求冲突" if overwrite else "本地恢复"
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
        elif row["asr_status"] == "done" and metadata.get("transcript_version"):
            action = "本地修复"
        elif row["asr_status"] == "done":
            action = "旧版结果待核实"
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


def selected_endpoint(args):
    name = args.endpoint or os.getenv("ASR_ENDPOINT") or "amd"
    if (
        not args.url
        and name.lower() == "amd"
        and not os.getenv("ASR_AMD_BASE_URL", "").strip()
    ):
        return delivery.endpoint_id(asr_amd.IDENTITY)
    ep = core.resolve_asr_endpoint(
        endpoint=args.endpoint or (None if args.url else name),
        url=args.url,
        include_words=True,
    )
    return delivery.endpoint_id(ep.base_url)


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


def prepare(db, row, cache, scanned):
    if core.scan_version(Path(row["video_path"]).stat()) != scanned:
        raise ValueError("扫描后源文件已替换")
    prepared = asr_media.prepare(row, cache)
    if prepared:
        if prepared.evidence["source_version"].rsplit(":", 1)[0] != scanned:
            raise ValueError("准备期间源文件已替换")
        core.check_version(Path(row["video_path"]), prepared.evidence["source_version"])
        if core.stamp(Path(row["video_path"])) != row["source_fingerprint"]:
            raise ValueError("准备期间源文件发生变化")
        db.mark_audio_done(
            row["id"],
            preset=prepared.preset,
            audio_path=prepared.path,
            duration_sec=prepared.seconds,
            media=prepared.evidence,
        )
        with db.lock:
            row = db.conn.execute(
                "SELECT * FROM media_items WHERE id=?", (row["id"],)
            ).fetchone()
    return row


def run_jobs(db, args, output, cache, pending, stop, failures):
    # Only the main thread communicates with M5. Keep one future ahead at most.
    done = partial_count = 0
    display = Display(len(pending))
    slots = threading.Semaphore(1)
    with (
        session(args, stop) as client,
        ThreadPoolExecutor(max_workers=1) as pool,
        display.bars,
    ):
        client.report = display
        client.health()
        delivery.cleanup(db, client)
        rows = {r["video_path"]: r for r in db.all_items()}
        pending.sort(key=lambda record: not rows[record[2]]["asr_task_id"])

        def start(record):
            return pool.submit(prepare, db, rows[record[2]], cache, record[6])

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
                notice = gap_notice(delivery.current(db, row["id"]))
                if notice:
                    partial_count += 1
                    print(record[3], notice, flush=True)
                if not args.keep_audio:
                    with db.lock:
                        saved = db.conn.execute(
                            "SELECT asr_status FROM media_items WHERE id=?",
                            (row["id"],),
                        ).fetchone()
                    audio = asr_media.cached_path(row, cache)
                    if (
                        saved[0] == "done"
                        and audio
                        and row["audio_version"] == core.file_version(audio)
                    ):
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
    return done, len(pending) - display.finished, partial_count


def restore_local(db, args, stop, row, paths, action):
    def restore():
        if action == "本地修复":
            delivery.repair(db, row, paths)
            return True
        endpoint = selected_endpoint(args) if args.endpoint or args.url else None
        return delivery.resume(db, row["id"], paths, endpoint)

    try:
        return restore()
    except delivery.MissingResponse:
        if (
            args.offline
            or not row["endpoint_id"]
            or selected_endpoint(args) != row["endpoint_id"]
        ):
            raise
        with session(args, stop) as client:
            delivery.fetch_original(db, row, client)
        return restore()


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
        jobs = list(
            plan(records, db.all_items(), output, args.overwrite, args.verify_source)
        )
        blocked = {
            "请求冲突",
            "提交待核实",
            "已有未登记结果",
            "原件摘要不符",
            "缺少原件摘要",
            "旧版结果待核实",
        }
        db.upsert_videos(
            output.name,
            [
                r[:6]
                for action, r in jobs
                if not args.offline and action in ("新增", "变更", "重做", "修复")
            ],
        )
        pointer = last_library()
        pointer.parent.mkdir(exist_ok=True)
        pointer.write_text(str(output), encoding="utf8")
        stop = threading.Event()
        pending = []
        failures = []
        rows = {r["video_path"]: r for r in db.all_items()}
        remaining = done = skipped = 0
        local_partial = skipped_partial = 0
        for action, record in jobs:
            print(action, record[3], flush=True)
            if action == "跳过":
                skipped += 1
                notice = gap_notice(rows[record[2]])
                if notice:
                    skipped_partial += 1
                    print(record[3], notice)
            elif action in blocked:
                failures.append((record[3], action))
            else:
                if args.offline and action not in ("本地修复", "本地恢复", "恢复"):
                    failures.append((record[3], "缺少完整本地证据，离线保留"))
                    continue
                row = rows[record[2]]
                try:
                    if action in ("本地修复", "本地恢复"):
                        paths = db.paths(row, output.parent, True)
                        restored = restore_local(db, args, stop, row, paths, action)
                        if restored:
                            done += 1
                            notice = gap_notice(delivery.current(db, row["id"]))
                            if notice:
                                local_partial += 1
                                print(record[3], notice)
                            if action == "本地恢复" and not args.keep_audio:
                                audio = asr_media.cached_path(row, cache)
                                if audio and row["audio_version"] == core.file_version(
                                    audio
                                ):
                                    audio.unlink()
                            continue
                    if (
                        action == "恢复"
                        and row["asr_phase"] == "writing"
                        and not row["receipt"]
                    ):
                        paths = db.paths(row, output.parent, True)
                        if core.intact(paths, row):
                            core.finish(db, row["id"])
                            done += 1
                            continue
                    if args.offline:
                        raise ValueError("缺少完整本地证据，离线保留")
                    if (
                        row["asr_task_id"]
                        and row["endpoint_id"]
                        and selected_endpoint(args) != row["endpoint_id"]
                    ):
                        raise ValueError("请使用提交时的原端点")
                    pending.append(record)
                except (
                    ValueError,
                    RuntimeError,
                    OSError,
                    sqlite3.Error,
                    KeyError,
                    TypeError,
                ) as exc:
                    failures.append((record[3], str(exc)))
                    db.update(row["id"], error=str(exc))
        if pending:
            completed, remaining, remote_partial = run_jobs(
                db, args, output, cache, pending, stop, failures
            )
            done += completed
            local_partial += remote_partial
        for name, reason in failures:
            print(f"{name}  {reason}", file=sys.stderr)
        print(
            f"完成 {done - local_partial}，部分对齐 {local_partial}，跳过 {skipped}"
            f"（含部分对齐 {skipped_partial}），失败或待核实 {len(failures)}，未处理 {remaining}"
        )
        return 2 if failures or stop.is_set() else 0


def main(argv=None):
    if os.name == "nt":
        for stream in (sys.stdout, sys.stderr):
            if not stream.isatty() and hasattr(stream, "reconfigure"):
                stream.reconfigure(encoding="utf-8")
    args = parser().parse_args(argv)
    try:
        if args.input == "migrate":
            if (
                not args.task_id
                or not args.output_dir
                or args.overwrite
                or args.endpoint
                or args.url
                or args.keep_audio
                or args.verify_source
            ):
                raise ValueError(
                    "用法 asr migrate 旧库路径 -o 独立目录 [--archive-dir 旧文件目录] [--evidence 证据.json]"
                )
            return delivery.migrate_archive(args, read_rows)
        if args.evidence or args.archive_dir:
            raise ValueError("历史证据参数仅限 migrate")
        if args.offline and (
            args.overwrite or args.input in ("health", "cancel", "cleanup")
        ):
            raise ValueError("离线模式不能重做或操作远端")
        if args.input == "cleanup":
            if args.dry_run or args.overwrite or not args.output_dir or args.task_id:
                raise ValueError("用法 asr cleanup -o 输出库 [--endpoint NAME]")
            db_path = args.output_dir.resolve() / ".asr/state.db"
            core.check_folder(db_path.parent, args.output_dir.resolve())
            if not delivery.safe(db_path).is_file():
                raise ValueError("找不到任务库")
            with (
                core.stage_lock(db_path, "run"),
                contextlib.closing(core.StateDB(db_path)) as db,
            ):
                pending = list(db.conn.execute("SELECT endpoint FROM cleanup"))
                if not pending:
                    return 0
                if not any(r[0] == selected_endpoint(args) for r in pending):
                    raise ValueError("请使用待清理任务的原端点")
                with session(args, threading.Event()) as client:
                    return 2 if delivery.cleanup(db, client) else 0
        if args.verify_source and (
            args.overwrite
            or args.dry_run
            or args.input in ("status", "cancel", "health")
        ):
            raise ValueError("--verify-source 仅用于实际扫描，不能与预览或重做合用")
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
        core.check_folder(db_path.parent, output)
        delivery.safe(db_path)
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
