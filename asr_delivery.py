"""Recoverable M5 receipts and publication. All writers hold the library run lock."""

from contextlib import closing
import hashlib
import json
import os
import re
import shutil
import sqlite3
import sys
import uuid
from pathlib import Path
from urllib.parse import quote

import asr_pipeline as core
import asr_transcript as transcript

ORDER = ("json", "txt", "srt")


class MissingResponse(ValueError):
    """Only a byte-identical response from the bound task can fill this gap."""


def digest(data):
    return hashlib.sha256(data).hexdigest()


def endpoint_id(url):
    # Never persist credentials or the ephemeral port of an SSH tunnel.
    return digest(url.rstrip("/").encode())


def encode(value):
    return json.dumps(value, ensure_ascii=False, separators=(",", ":"), allow_nan=False)


def current(db, item):
    with db.lock:
        row = db.conn.execute(
            "SELECT * FROM media_items WHERE id=?", (item,)
        ).fetchone()
    if row is None:
        raise ValueError("未登记的媒体")
    return dict(row)


def safe(path):
    if (
        path.is_symlink()
        or path.is_junction()
        or path.resolve() != path
        or (path.exists() and (not path.is_file() or path.stat().st_nlink != 1))
    ):
        raise ValueError(f"文件路径不安全 {path}")
    return path


def folder(db, receipt):
    key = receipt["key"]
    if not isinstance(key, str) or not re.fullmatch("[0-9a-f]{32}", key):
        raise ValueError("暂存标识无效")
    root = db.path.parent
    path = root / "results" / key
    core.check_folder(path, root)
    return path


def _sync_dir(path):
    if os.name == "posix":
        fd = os.open(path, os.O_RDONLY | os.O_DIRECTORY)
        try:
            os.fsync(fd)
        finally:
            os.close(fd)


def _write(path, data):
    safe(path)
    with path.open("xb") as f:
        if f.write(data) != len(data):
            raise OSError("暂存件写入不完整")
        f.flush()
        os.fsync(f.fileno())
    _sync_dir(path.parent)


def _replace(src, dst):
    os.replace(safe(src), safe(dst))
    _sync_dir(dst.parent)
    if src.parent != dst.parent:
        _sync_dir(src.parent)


def atomic(path, data):
    tmp = path.with_name("." + uuid.uuid4().hex + ".tmp")
    try:
        _write(tmp, data)
        _replace(tmp, path)
    finally:
        tmp.unlink(missing_ok=True)


def _read(path, expected):
    data = safe(path).read_bytes()
    if digest(data) != expected:
        raise ValueError(f"文件摘要不符 {path.name}")
    return data


def _matches(path, expected):
    return safe(path).is_file() and digest(path.read_bytes()) == expected


def binding(row):
    result = {
        k: row[k]
        for k in (
            "id",
            "endpoint_id",
            "asr_fingerprint",
            "asr_task_id",
            "source_version",
            "source_sha256",
            "audio_sha256",
            "audio_stream_index",
            "video_path",
            "source_duration_ms",
            "time_mapping",
            "video_rel_path",
        )
    }
    # Do not change a legacy strict-mode receipt on upgrade.
    for key in ("allow_partial_alignment", "alignment_conflict"):
        if key in row.keys() and row[key]:
            result[key] = True
    return result


def check_source(row):
    source = Path(row["video_path"])
    if not row["source_version"] or not row["source_sha256"]:
        raise ValueError("缺少原件身份，保留响应等待核实")
    core.check_version(source, row["source_version"])
    if core.stamp(source) != row["source_fingerprint"]:
        raise ValueError("媒体已变更")


def _envelope(raw, task):
    obj = json.loads(raw)
    if (
        not isinstance(obj, dict)
        or obj.get("task_id") != task
        or obj.get("status") != "completed"
    ):
        raise ValueError("暂存响应任务或完成状态不符")


def _receipt(db, row, endpoint):
    info = transcript.parse(row["receipt"])
    if (
        not isinstance(info, dict)
        or info.get("binding") != binding(row)
        or info.get("document") != row["transcript_id"]
        or (endpoint and endpoint != row["endpoint_id"])
    ):
        raise ValueError("暂存响应与任务、端点或原件不匹配")
    if row["time_mapping"]:
        mapping = transcript.parse(row["time_mapping"])
        if not isinstance(mapping, dict):
            raise ValueError("时间映射无效")
        if (
            mapping.get("method") in ("piecewise_pts", "single_gap_pts")
            or "binding_sha256" in mapping
        ):
            import asr_piecewise

            asr_piecewise.validate(mapping, row)
    return info, folder(db, info)


def receive(db, item, raw):
    """Record intent before creating any file. Keep the exact HTTP body."""
    row = current(db, item)
    _envelope(raw, row["asr_task_id"])
    sha = digest(raw)
    if row["receipt"]:
        info, root = _receipt(db, row, row["endpoint_id"])
        if info["sha256"] != sha:
            raise ValueError("同一任务的响应摘要改变")
    else:
        info = {"key": uuid.uuid4().hex, "sha256": sha, "binding": binding(row)}
        root = folder(db, info)
    db.update(item, receipt=encode(info), asr_phase="receiving")
    root.mkdir(parents=True, exist_ok=True, mode=0o700)
    _sync_dir(root.parent)
    if shutil.disk_usage(root).free < len(raw):
        raise OSError("磁盘空间不足，已保留接收记录")
    part = root / "response.part"
    if safe(part).exists():
        if _matches(part, sha):
            return
        _replace(part, root / ("partial-" + uuid.uuid4().hex))
    _write(part, raw)


def _register(db, row, info, root):
    path = root / "response"
    part = root / "response.part"
    selected = path if _matches(path, info["sha256"]) else part
    if not _matches(selected, info["sha256"]):
        raise MissingResponse("暂存不完整或摘要不符，需要核实原任务")
    raw = _read(selected, info["sha256"])
    _envelope(raw, row["asr_task_id"])
    if selected == part:
        _replace(part, path)
        _read(path, info["sha256"])
    if not row["transcript_id"] or row["asr_phase"] == "receiving":
        identity = row["transcript_id"] or str(uuid.uuid4())
        info["document"] = identity
        db.update(
            row["id"],
            transcript_id=identity,
            receipt=encode(info),
            asr_phase="received",
        )
        row = current(db, row["id"])
    return row, raw


def _summary(document):
    return {
        "version": document["schema_version"],
        "gaps": sum("alignment_error" in s for s in document["segments"]),
    }


def _convert(row, raw, *, legacy_positions=False):
    notes = []
    if not row["asr_task_id"] and not row["endpoint_id"]:
        row = dict(row, digests={"json": transcript.parse(row["receipt"])["sha256"]})
    document = transcript.convert(
        raw,
        row,
        transcript_id=row["transcript_id"],
        diagnostics=notes,
        _legacy_positions=legacy_positions,
    )
    txt, srt = transcript.render(document)
    return (
        {"json": encode(document).encode(), "txt": txt, "srt": srt},
        notes,
        _summary(document),
    )


def _prepare(db, row, root, paths, data, notes, summary):
    # Prior files remain visible until every replacement and backup is durable.
    old = {}
    paths["json"].parent.mkdir(exist_ok=True, parents=True)
    required = sum(map(len, data.values())) + sum(
        p.stat().st_size for p in paths.values() if safe(p).exists()
    )
    if shutil.disk_usage(root).free < required:
        raise OSError("磁盘空间不足，保留旧版和已登记响应")
    for key in ORDER:
        path = paths[key]
        if safe(path).exists():
            saved = path.read_bytes()
            old[key] = digest(saved)
            atomic(root / ("old." + key), saved)
            _read(root / ("old." + key), old[key])
        atomic(root / ("new." + key), data[key])
    manifest = {
        "old": old,
        "new": {k: digest(data[k]) for k in ORDER},
        "document": row["transcript_id"],
        "notes": notes,
        "summary": summary,
    }
    check_source(row)
    db.update(row["id"], asr_phase="writing", writing=encode(manifest))
    return manifest


def _rollback(db, row, root, paths, manifest):
    old = manifest["old"]
    backup = {k: _read(root / ("old." + k), v) for k, v in old.items()}
    for k in ORDER:
        path = safe(paths[k])
        if k in backup:
            if not _matches(path, old[k]):
                atomic(path, backup[k])
        elif _matches(path, manifest["new"][k]):
            path.unlink()
            _sync_dir(path.parent)
    for k in old:
        _read(paths[k], old[k])
    db.update(row["id"], asr_phase="received", writing=None)


def _commit(db, row, manifest):
    # Publication and the cleanup outbox share a single commit.
    item = row["id"]
    saved = {
        **row,
        "digests": encode(manifest["new"]),
        "transcript_version": manifest.get("summary", {}).get(
            "version", transcript.VERSION
        ),
    }
    info = transcript.parse(saved["receipt"])
    info["notes"] = manifest["notes"]
    if "summary" in manifest:
        info["summary"] = manifest["summary"]
    saved["receipt"] = encode(info)
    with db.lock, db.conn as c:
        c.execute("BEGIN IMMEDIATE")
        now = current(db, item)
        if (
            now["writing"] != encode(manifest)
            or binding(now) != binding(row)
            or now["transcript_id"] != manifest["document"]
        ):
            raise ValueError("写入期间任务记录改变")
        check_source(row)
        c.execute(
            """UPDATE media_items SET asr_status='done',asr_phase=NULL,asr_task_id=NULL,
                      error=NULL,progress=100,digests=?,transcript_version=?,published=?,writing=NULL,receipt=?
                      WHERE id=?""",
            (
                saved["digests"],
                saved["transcript_version"],
                core.publication(saved),
                saved["receipt"],
                item,
            ),
        )
        if row["endpoint_id"] and row["asr_task_id"]:
            c.execute(
                "INSERT INTO cleanup VALUES(?,?,?,?)",
                (row["endpoint_id"], row["asr_task_id"], item, row["transcript_id"]),
            )


def _publish(db, row, root, paths, manifest):
    if row["transcript_id"] != manifest["document"]:
        raise ValueError("写入组身份不符")
    todo = []
    for key in ORDER:
        expected = manifest["new"][key]
        if _matches(paths[key], expected):
            continue
        candidate = root / ("new." + key)
        if not _matches(candidate, expected):
            _rollback(db, row, root, paths, manifest)
            return False
        todo.append((candidate, paths[key]))
    try:
        for src, dest in todo:
            check_source(row)
            _replace(src, dest)
        for key in ORDER:
            data = _read(paths[key], manifest["new"][key])
            if key == "json":
                document = transcript.parse(data)
                expected = manifest.get(
                    "summary", {"version": transcript.VERSION, "gaps": 0}
                )
                if (
                    document.get("id") != row["transcript_id"]
                    or _summary(document) != expected
                ):
                    raise ValueError("写入组版本或缺口计数不符")
        _commit(db, row, manifest)
    except (OSError, ValueError):
        try:
            check_source(row)
        except (OSError, ValueError):
            _rollback(db, row, root, paths, manifest)
        raise
    # Retain the registered response as the local repair source.
    for key in ORDER:
        for prefix in ("old.", "new."):
            safe(root / (prefix + key)).unlink(missing_ok=True)
    return True


def resume(db, item, paths, endpoint=None):
    """Return False only when the original endpoint must be queried."""
    row = current(db, item)
    if not row["receipt"]:
        return False
    info, root = _receipt(db, row, endpoint)
    if row["writing"]:
        manifest = transcript.parse(row["writing"])
        try:
            check_source(row)
        except (OSError, ValueError):
            _rollback(db, row, root, paths, manifest)
            raise
        if _publish(db, row, root, paths, manifest):
            return True
        row = current(db, item)
    if (
        not safe(root / "response").exists()
        and not safe(root / "response.part").exists()
    ):
        return False
    row, raw = _register(db, row, info, root)
    check_source(row)
    data, notes, summary = _convert(row, raw)
    manifest = _prepare(db, row, root, paths, data, notes, summary)
    if not _publish(db, row, root, paths, manifest):
        raise ValueError("新文件不完整，已恢复旧版")
    return True


def repair(db, row, paths):
    """Repair only from a verified document or its exact registered response."""
    expected = transcript.parse(row["digests"])
    if _matches(paths["json"], expected["json"]):
        document = transcript.parse(paths["json"].read_bytes())
        if (
            document.get("id") != row["transcript_id"]
            or document.get("schema_version") != row["transcript_version"]
        ):
            raise ValueError("文档 ID 冲突")
        txt, srt = transcript.render(document)
        files = {"txt": txt, "srt": srt}
    else:
        if not row["receipt"]:
            raise ValueError("缺少可信 JSON 和暂存响应，需要显式重做")
        info = transcript.parse(row["receipt"])
        bound = dict(row, asr_task_id=info["binding"]["asr_task_id"])
        info, root = _receipt(db, bound, None)
        if not _matches(root / "response", info["sha256"]):
            raise MissingResponse(
                "缺少可信 JSON 和完整暂存响应，需查询原任务或显式重做"
            )
        raw = _read(root / "response", info["sha256"])
        files, _, summary = _convert(bound, raw)
        if digest(files["json"]) != expected["json"]:
            # Pre-upgrade receipts can require all-null positions for a mixed segment.
            # The original digest remains mandatory for every reconstructed file.
            files, _, summary = _convert(bound, raw, legacy_positions=True)
        if (
            summary["version"] != row["transcript_version"]
            or info.get("summary", summary) != summary
        ):
            raise ValueError("暂存件与已发布格式不符")
    if any(digest(data) != expected[k] for k, data in files.items()):
        raise ValueError("本地重建摘要不一致")
    check_source(row)
    paths["json"].parent.mkdir(parents=True, exist_ok=True)
    for k, data in files.items():
        if not _matches(paths[k], expected[k]):
            atomic(paths[k], data)
    if not core.intact(paths, row):
        raise ValueError("三件套校验失败")
    db.update(row["id"], error=None)


def fetch_original(db, row, client):
    info = transcript.parse(row["receipt"])
    task = info["binding"]["asr_task_id"]
    bound = dict(row, asr_task_id=task)
    info, root = _receipt(db, bound, endpoint_id(client.ep.base_url))
    if (
        not task
        or not row["endpoint_id"]
        or core.request_fingerprint(
            bound, Path(row["audio_path"]), client.ep, client.args, submitted=True
        )
        != row["asr_fingerprint"]
    ):
        raise ValueError("无法确认原请求，需核实或显式重做")
    check_source(row)
    raw = client.poll(task, db, row["id"])
    _envelope(raw, task)
    if digest(raw) != info["sha256"]:
        raise ValueError("原任务响应已变化，禁止替换")
    check_source(row)
    root.mkdir(parents=True, exist_ok=True, mode=0o700)
    atomic(root / "response", raw)
    _read(root / "response", info["sha256"])


def read_published(db, item, paths):
    """Read one committed generation even if another process is replacing files."""
    row = current(db, item)
    if row["asr_status"] != "done" or row["writing"] or not row["transcript_version"]:
        raise ValueError("无已确认的转录交付")
    hashes = transcript.parse(row["digests"])
    data = {k: _read(paths[k], hashes[k]) for k in ORDER}
    document = transcript.parse(data["json"])
    if (
        document.get("id") != row["transcript_id"]
        or document.get("schema_version") != row["transcript_version"]
    ):
        raise ValueError("已发布文档的身份或版本冲突")
    transcript.validate(document)
    if current(db, item)["published"] != row["published"]:
        raise ValueError("读取期间发布版本已改变")
    return data


def read_single(output, source):
    """Return {filename: original bytes} for one completed single-input CLI library."""
    output = Path(output).resolve(strict=True)
    db_path = safe(output / ".asr/state.db")
    if not db_path.is_file():
        raise ValueError("找不到任务库")
    with core.stage_lock(db_path, "run"), closing(core.StateDB(db_path)) as db:
        rows = db.conn.execute("SELECT * FROM media_items LIMIT 2").fetchall()
        if len(rows) != 1 or Path(rows[0]["video_path"]) != Path(source).resolve(
            strict=True
        ):
            raise ValueError("需要与输入匹配的单文件输出库")
        row = rows[0]
        core.check_version(Path(row["video_path"]), row["source_version"])
        paths = db.paths(row, output.parent, True)
        data = read_published(db, row["id"], paths)
        return {paths[k].name: value for k, value in data.items()}


def cleanup(db, client, item=None):
    endpoint = endpoint_id(client.ep.base_url)
    with db.lock:
        tasks = list(
            db.conn.execute(
                "SELECT * FROM cleanup WHERE endpoint=? AND (? IS NULL OR item=?)",
                (endpoint, item, item),
            )
        )
    failures = 0
    for _, task, owner, document in tasks:
        try:
            if not task.strip() or task in (".", ".."):
                raise ValueError("任务标识无效")
            row = current(db, owner)
            paths = db.paths(row, db.path.parent.parent.parent, True)
            if row["transcript_id"] == document:
                info, _ = _receipt(db, dict(row, asr_task_id=task), endpoint)
                if (
                    info["binding"]["asr_task_id"] != task
                    or row["endpoint_id"] != endpoint
                ):
                    raise ValueError("清理归属冲突")
            if (
                not core.intact(paths, row)
                or row["asr_status"] != "done"
                or row["writing"]
            ):
                raise ValueError("本地交付尚未核实")
            try:
                client.request(
                    "DELETE", "/v1/asr/tasks/" + quote(task, safe=""), timeout=30.0
                )
            except core.AsrHttpError as exc:
                if exc.status != 404:
                    raise
            with db.lock, db.conn as c:
                c.execute(
                    "DELETE FROM cleanup WHERE endpoint=? AND task=? AND item=? AND document=?",
                    (endpoint, task, owner, document),
                )
        except (
            ValueError,
            TypeError,
            KeyError,
            OSError,
            RuntimeError,
            sqlite3.Error,
        ) as exc:
            failures += 1
            print(
                f"本地已完成，远端清理待重试 {task} ({type(exc).__name__})",
                file=sys.stderr,
            )
    return failures


def _archive(row, archive, evidence, output):
    """Read and authenticate a complete legacy publication without modifying it."""
    import asr_media

    if (
        row.get("transcript_version")
        or row.get("receipt")
        or not (
            (row["asr_status"] == "done" and not row["asr_phase"])
            or row["asr_phase"] == "writing"
        )
    ):
        raise ValueError("只迁移旧格式，未交付任务请先在原库恢复")
    hashes = transcript.parse(row["digests"] or "{}")
    if not isinstance(hashes, dict) or not all(hashes.get(k) for k in ORDER):
        raise ValueError("缺少原三件套摘要")
    if archive:
        paths = core.build_output_paths(
            archive.parent, archive.name, row["video_rel_path"], True
        )
    else:
        paths = {k: Path(row[k + "_path"]) for k in ORDER}
    for path in paths.values():
        if path.is_relative_to(output) or output == path.parent:
            raise ValueError("必须使用独立输出目录")
    original = {k: _read(paths[k], hashes[k]) for k in ORDER}
    raw = original["json"]
    obj = transcript.parse(raw)
    if not isinstance(obj, dict) or (
        row["asr_task_id"] and obj.get("task_id") != row["asr_task_id"]
    ):
        raise ValueError("归档与旧任务冲突")
    extra = evidence.get(hashes["json"], {})
    if not isinstance(extra, dict):
        raise TypeError("历史证据无效")
    fields = {}
    for key in (
        "source_sha256",
        "source_duration_ms",
        "audio_stream_index",
        "time_mapping",
    ):
        value = row.get(key)
        if key == "time_mapping" and isinstance(value, str):
            value = transcript.parse(value)
        if value is not None and key in extra and extra[key] != value:
            raise ValueError(f"历史证据冲突 {key}")
        if value is None:
            value = extra.get(key)
        if value is None:
            raise ValueError(f"缺少已核实证据 {key}")
        fields[key] = encode(value) if key == "time_mapping" else value
    media = safe(Path(row["video_path"]))
    clock = transcript.parse(fields["time_mapping"])
    if not isinstance(clock, dict):
        raise TypeError("时间映射无效")
    if clock.get("mode") == "archive_mp3":
        anchors = clock.get("anchors", [])
        if (
            row.get("audio_preset") != "asr-mp3"
            or not re.fullmatch("[0-9a-f]{64}", clock.get("upload_sha256", ""))
            or len(anchors) < 3
            or not all(
                len(a) == 3 and abs(a[1]) <= 16 and 0.9 <= a[2] <= 1 for a in anchors
            )
        ):
            raise ValueError("旧 MP3 缺少已核验的上传摘要和时钟锚点")
        upload = Path(row["audio_path"])
        if (
            upload.exists()
            and asr_media.digest(upload, core.file_version(upload))
            != clock["upload_sha256"]
        ):
            raise ValueError("旧 MP3 摘要冲突")
    version = core.file_version(media)
    if (
        media.is_relative_to(output)
        or core.stamp(media) != row["source_fingerprint"]
        or asr_media.digest(media, version) != fields["source_sha256"]
    ):
        raise ValueError("历史原件位置、版本或摘要冲突")
    fields.update(
        source_version=version,
        asr_task_id=obj.get("task_id"),
        asr_fingerprint=digest(
            encode([row["video_path"], hashes["json"], fields]).encode()
        ),
    )
    # Validate even on dry run. Never persist the preview ID.
    transcript.convert(raw, {**row, **fields}, transcript_id=str(uuid.uuid4()))
    return fields, raw


def _import(db, output, row, fields, raw):
    media = Path(row["video_path"])
    rel = row["video_rel_path"]
    paths = core.build_output_paths(output.parent, output.name, rel, True)
    core.check_folder(paths["json"].parent, output)
    if ".asr" in (p.casefold() for p in Path(rel).parts):
        raise ValueError("输出与私有目录冲突")
    saved = next(
        (dict(r) for r in db.all_items() if r["video_path"] == str(media)), None
    )
    if not saved or not saved["asr_fingerprint"]:
        if any(safe(path).exists() for path in paths.values()):
            raise ValueError("不覆盖未登记文件")
        st = media.stat()
        with db.lock, db.conn as c:
            if saved:
                raise ValueError("目标库已登记其他来源")
            item = c.execute(
                """INSERT INTO media_items
                (source_group,video_id,title,video_path,video_rel_path,slot,source_fingerprint,
                 asr_status,asr_phase,asr_fingerprint,asr_task_id,source_version,source_sha256,
                 source_duration_ms,audio_stream_index,time_mapping,json_path,txt_path,srt_path)
                 VALUES(?,?,?,?,?,?,?,'running','receiving',?,?,?,?,?,?,?,?,?,?)""",
                (
                    output.name,
                    row["video_id"],
                    row["title"],
                    str(media),
                    rel,
                    os.path.normcase(str(core.slot(output.name, rel))),
                    f"{st.st_size}:{st.st_mtime_ns}",
                    fields["asr_fingerprint"],
                    fields["asr_task_id"],
                    fields["source_version"],
                    fields["source_sha256"],
                    fields["source_duration_ms"],
                    fields["audio_stream_index"],
                    fields["time_mapping"],
                    *(str(paths[k]) for k in ORDER),
                ),
            ).lastrowid
    else:
        item = saved["id"]
        if (
            saved["endpoint_id"]
            or saved["asr_fingerprint"] != fields["asr_fingerprint"]
            or saved["video_rel_path"] != rel
            or db.paths(saved, output.parent, True) != paths
        ):
            raise ValueError("目标已属于其他归档或媒体")
        if saved["asr_status"] == "done":
            if not core.intact(paths, saved):
                repair(db, saved, paths)
            return saved["transcript_id"]
        if saved["receipt"] and resume(db, item, paths):
            return current(db, item)["transcript_id"]
    receive(db, item, raw)
    if not resume(db, item, paths):
        raise ValueError("缺少已登记归档")
    return current(db, item)["transcript_id"]


def migrate_archive(args, read_rows):
    from contextlib import ExitStack, closing

    source = Path(args.task_id).resolve(strict=True)
    output = args.output_dir.resolve()
    archive = args.archive_dir.resolve(strict=True) if args.archive_dir else None
    old_root = source.parent.parent if source.parent.name == ".asr" else source.parent
    if not output.name or any(
        output.is_relative_to(p) or p.is_relative_to(output)
        for p in (old_root, archive)
        if p
    ):
        raise ValueError("迁移目录与旧库或归档必须分开")
    rows = read_rows(safe(source))
    evidence = transcript.parse(args.evidence.read_bytes()) if args.evidence else {}
    if not isinstance(evidence, dict) or not rows:
        raise ValueError("无效证据或空归档")
    dest = output / ".asr/state.db"
    core.check_folder(dest.parent, output)
    safe(dest)
    failures = 0
    with ExitStack() as stack:
        db = None
        for old in rows:
            try:
                fields, raw = _archive(dict(old), archive, evidence, output)
                if args.dry_run:
                    print("可迁移", old["video_rel_path"])
                    continue
                if db is None:
                    stack.enter_context(core.stage_lock(dest, "run"))
                    db = stack.enter_context(closing(core.StateDB(dest)))
                identity = _import(db, output, dict(old), fields, raw)
                print("已迁移", old["video_rel_path"], identity)
            except (ValueError, TypeError, OSError, sqlite3.Error, KeyError) as exc:
                failures += 1
                print(old["video_rel_path"], "待核实", exc, file=sys.stderr)
    return 2 if failures else 0
