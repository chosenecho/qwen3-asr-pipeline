#!/usr/bin/env python3
"""Batch media extraction and resumable Qwen ASR. Python 3.12+, ffmpeg/ffprobe."""

from __future__ import annotations

import argparse
import concurrent.futures
import contextlib
import hashlib
import math
import json
import mimetypes
import os
import re
import signal
import sqlite3
import subprocess
import sys
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
import uuid
from dataclasses import dataclass
from email.utils import parsedate_to_datetime
from pathlib import Path
from typing import Any


REPO_ROOT = Path(__file__).resolve().parent


DEFAULT_DB_PATH = REPO_ROOT / "data/pipeline-v2.db"
DEFAULT_AUDIO_DIR = REPO_ROOT / "data/audio-v2"
DEFAULT_TRANSCRIPT_DIR = REPO_ROOT / "data/transcripts-v2"

VIDEO_EXTENSIONS = {".mp4", ".mkv", ".mov", ".webm", ".flv", ".avi", ".m4v", ".ts"}
AUDIO_EXTENSIONS = {".mp3", ".m4a", ".opus", ".wav", ".aac", ".flac", ".ogg", ".wma"}
MEDIA_EXTENSIONS = VIDEO_EXTENSIONS | AUDIO_EXTENSIONS
DONE_ASR_STATUSES = {"completed", "succeeded", "success", "done", "finished"}
FAIL_ASR_STATUSES = {"failed", "error", "cancelled", "canceled"}

BV_PATTERN = re.compile(r"\[(BV[0-9A-Za-z_]+|av\d+|[A-Za-z0-9_-]{8,})\]")


AUDIO_PRESETS = {
    "asr-mp3": (".mp3", "-ac 1 -ar 16000 -c:a libmp3lame -b:a 48k"),
    "copy": (".m4a", "-c:a copy -movflags +faststart"),
    "opus": (".opus", "-ac 1 -ar 16000 -c:a libopus -b:a 32k -application voip"),
    "wav": (".wav", "-ac 1 -ar 16000 -c:a pcm_s16le"),
}


def probe_duration_sec(path):
    try:
        result = subprocess.run(["ffprobe", "-v", "error", "-show_entries", "format=duration",
                                 "-of", "csv=p=0", str(path)], capture_output=True, timeout=30)
        value = float(result.stdout)
        if value >= 0 and math.isfinite(value):
            return value
    except (OSError, ValueError, subprocess.TimeoutExpired):
        return None


def stamp(path):
    st = path.stat()
    return f"{st.st_size}:{st.st_mtime_ns}"


def scan_version(st):
    return f"{st.st_size}:{st.st_mtime_ns}:{st.st_dev}:{st.st_ino}"


def file_version(path):
    """Also track in-place writes even when the modification time is restored."""
    if path.is_symlink() or not path.is_file():
        raise ValueError(f"Missing or unsafe media: {path}")
    st = path.stat()
    if os.name == "nt":
        # st_ctime on Windows is creation time. FILE_BASIC_INFO also carries
        # ChangeTime (the fourth LARGE_INTEGER), distinct from LastWriteTime.
        import ctypes
        import msvcrt
        basic = (ctypes.c_int64 * 5)()
        with path.open("rb") as stream:
            handle = ctypes.c_void_p(msvcrt.get_osfhandle(stream.fileno()))
            if not ctypes.windll.kernel32.GetFileInformationByHandleEx(
                    handle, 0, ctypes.byref(basic), ctypes.sizeof(basic)):
                raise ctypes.WinError()
            changed = basic[3]
    else:
        changed = st.st_ctime_ns
    return f"{scan_version(st)}:{changed}"


def check_version(path, expected):
    if expected and file_version(path) != expected:
        raise ValueError(f"文件版本已变化，保留原任务并停止关联: {path}")


def slot(group, relative):
    path = Path(group) / relative
    if (not Path(group).name or not Path(relative).name or Path(group).anchor or Path(relative).anchor or ".." in path.parts
            or any(part.endswith((" ", ".")) or ":" in part or Path(part).is_reserved() for part in path.parts)):
        raise ValueError("Unsafe output path")
    name = path.stem if path.suffix.lower() in MEDIA_EXTENSIONS else path.name
    return path.with_name(name)


def check_folder(folder, root):
    # A linked directory could let different lexical slots target the same file.
    if not folder.is_relative_to(root):
        raise ValueError(f"Output directory alias: {folder}")
    resolved = folder.resolve()
    # On Windows a concurrent mkdir can transiently leave the extended-length
    # prefix on resolve(). Re-check the real path without stripping aliases.
    if os.name == "nt" and str(resolved) == "\\\\?\\" + str(folder):
        resolved = folder.resolve()
    if resolved != folder:
        raise ValueError(f"Output directory alias: {folder}")


def build_audio_output_path(audio_root, relative_path, preset_ext, **_):
    stem = slot("audio", relative_path).relative_to("audio")
    return audio_root / stem.parent / (stem.name + preset_ext)


def build_output_paths(root, group, relative_path, save_json=False, **_):
    base = root / slot(group, relative_path)
    return {ext: base.with_name(base.name + "." + ext) for ext in (("txt", "srt", "json") if save_json else ("txt", "srt"))}


def contents(paths, text, subtitle, payload):
    data = {"txt": text + ("\n" if text and not text.endswith("\n") else ""), "srt": subtitle}
    if "json" in paths:
        data["json"] = json.dumps(payload, ensure_ascii=False, separators=(",", ":"))
    return {key: value.encode() for key, value in data.items()}


def write_transcript(paths, text, subtitle, payload):
    data = contents(paths, text, subtitle, payload)
    paths["txt"].parent.mkdir(parents=True, exist_ok=True)
    with contextlib.ExitStack() as cleanup:
        staged = {}
        for key, dest in paths.items():
            tmp = dest.with_name(f".{uuid.uuid4().hex}.tmp")
            cleanup.callback(tmp.unlink, missing_ok=True)
            tmp.write_bytes(data[key])
            staged[tmp] = dest
        for tmp, dest in staged.items():
            os.replace(tmp, dest)


SCHEMA_V2 = """
CREATE TABLE media_items(
    id INTEGER PRIMARY KEY, source_group TEXT NOT NULL, video_id TEXT NOT NULL, title TEXT,
    video_path TEXT UNIQUE NOT NULL, video_rel_path TEXT NOT NULL, slot TEXT UNIQUE,
    source_fingerprint TEXT, duration_sec REAL, audio_path TEXT, audio_preset TEXT, audio_fingerprint TEXT,
    audio_status TEXT DEFAULT 'pending', asr_status TEXT DEFAULT 'pending', asr_phase TEXT,
    asr_task_id TEXT, asr_fingerprint TEXT, progress REAL, error TEXT,
    txt_path TEXT COLLATE NOCASE, srt_path TEXT COLLATE NOCASE, json_path TEXT COLLATE NOCASE,
    digests TEXT
);
CREATE INDEX by_group ON media_items(source_group,id);
CREATE UNIQUE INDEX txt_owner ON media_items(txt_path);
CREATE UNIQUE INDEX srt_owner ON media_items(srt_path);
CREATE UNIQUE INDEX json_owner ON media_items(json_path);
PRAGMA user_version=2;
PRAGMA application_id=1095979570;
"""
MEDIA_FIELDS = {
    "source_sha256": "TEXT", "source_version": "TEXT", "source_duration_ms": "INTEGER",
    "audio_stream_index": "INTEGER", "time_mapping": "TEXT",
    "audio_sha256": "TEXT", "audio_version": "TEXT",
}
# Metadata of the last committed output must survive preparation of a replacement.
V3_FIELDS = {**MEDIA_FIELDS, "transcript_id": "TEXT", "transcript_version": "TEXT",
             "published": "TEXT"}
UPGRADE = [f"ALTER TABLE media_items ADD COLUMN {name} {kind}" for name, kind in V3_FIELDS.items()]
SCHEMA_V3 = SCHEMA_V2 + ";".join(UPGRADE) + ";PRAGMA user_version=3;"
DELIVERY = [
    "ALTER TABLE media_items ADD COLUMN endpoint_id TEXT",
    "ALTER TABLE media_items ADD COLUMN receipt TEXT",
    "ALTER TABLE media_items ADD COLUMN writing TEXT",
    "CREATE TABLE cleanup(endpoint TEXT, task TEXT, item INTEGER NOT NULL, document TEXT NOT NULL, "
    "PRIMARY KEY(endpoint,task))",
]
SCHEMA_V4 = SCHEMA_V3 + ";".join(DELIVERY) + ";PRAGMA user_version=4;"
ALIGNMENT = [
    f"ALTER TABLE media_items ADD COLUMN {key} INTEGER NOT NULL DEFAULT 0 CHECK({key} IN (0,1))"
    for key in ("allow_partial_alignment", "alignment_conflict")
]
SCHEMA = SCHEMA_V4 + ";".join(ALIGNMENT) + ";PRAGMA user_version=5;"


def schema_objects(conn):
    return {(kind, name): " ".join(sql.split()) for kind, name, sql in conn.execute(
        "SELECT type,name,sql FROM sqlite_master WHERE sql IS NOT NULL AND name NOT LIKE 'sqlite_%'")}


def validate_schema(conn):
    version = conn.execute("PRAGMA user_version").fetchone()[0]
    if version not in (2, 3, 4, 5) or conn.execute("PRAGMA application_id").fetchone()[0] != 1095979570:
        raise ValueError("Unknown pipeline database")
    with contextlib.closing(sqlite3.connect(":memory:")) as reference:
        reference.executescript({2: SCHEMA_V2, 3: SCHEMA_V3, 4: SCHEMA_V4, 5: SCHEMA}[version])
        if schema_objects(conn) != schema_objects(reference):
            raise ValueError("Unexpected pipeline table or indexes")
    return version


def read_database(path):
    # A non-empty WAL needs a shared-memory index. Never create one for preview.
    wal = Path(str(path) + "-wal")
    query = "?mode=ro&immutable=1"
    if wal.exists() and wal.stat().st_size:
        if not Path(str(path) + "-shm").is_file():
            raise ValueError("任务库 WAL 尚未恢复，无法安全预览")
        query = "?mode=ro"
    return sqlite3.connect(path.resolve().as_uri() + query, uri=True)


def migrate(conn, path, version):
    # Caller holds BEGIN IMMEDIATE. A second reader backs up the committed WAL
    # snapshot without trying to back up its own write transaction.
    backup = path.with_name(f"{path.name}.v{version}-{uuid.uuid4().hex}.bak")
    with contextlib.closing(sqlite3.connect(path.resolve().as_uri()+"?mode=ro", uri=True)) as src, \
            contextlib.closing(sqlite3.connect(backup)) as dest:
        src.backup(dest)
        if dest.execute("PRAGMA integrity_check").fetchone()[0] != "ok" or validate_schema(dest) != version:
            raise ValueError("Invalid migration backup")
    for statement in (UPGRADE if version == 2 else []) + (DELIVERY if version < 4 else []) + ALIGNMENT:
        conn.execute(statement)
    conn.execute("PRAGMA user_version=5")
    for row in conn.execute("SELECT * FROM media_items WHERE asr_status='done' AND published IS NULL"):
        conn.execute("UPDATE media_items SET published=? WHERE id=?", (publication(row), row["id"]))
    validate_schema(conn)


def publication(row):
    keys = (*MEDIA_FIELDS, "source_fingerprint", "audio_fingerprint", "asr_fingerprint",
            "txt_path", "srt_path", "json_path", "digests", "transcript_id", "transcript_version",
            "receipt", "endpoint_id", "allow_partial_alignment", "alignment_conflict")
    values = dict(row)
    return json.dumps({key: values.get(key) for key in keys}, ensure_ascii=False)


CLEAR = dict(allow_partial_alignment=0, alignment_conflict=0, asr_status="pending", asr_task_id=None, asr_fingerprint=None, asr_phase=None,
             receipt=None, endpoint_id=None, writing=None,
             digests=None, progress=0, error=None, transcript_id=None, transcript_version=None)


IDLE_ASR = """asr_status <> 'running' AND asr_task_id IS NULL
              AND coalesce(asr_phase,'') NOT IN ('submitting','submission_unknown')"""


class StateDB:
    def __init__(self, db_path, *, readonly=False):
        for suffix in ("", "-wal", "-shm", "-journal"):
            candidate = Path(str(db_path) + suffix)
            if (candidate.is_symlink() or candidate.is_junction()
                    or (candidate.exists() and (not candidate.is_file() or candidate.stat().st_nlink != 1))):
                raise ValueError("Unsafe database path")
        self.path = db_path.resolve()
        if not readonly:
            db_path.parent.mkdir(parents=True, exist_ok=True)
        self.conn = c = read_database(db_path) if readonly else sqlite3.connect(
            db_path, timeout=30, check_same_thread=False)
        self.lock = threading.RLock()
        self.checked = set()
        c.row_factory = sqlite3.Row
        try:
            if readonly:
                validate_schema(c)
                return
            with c:
                c.execute("BEGIN IMMEDIATE")
                app = c.execute("PRAGMA application_id").fetchone()[0]
                version = c.execute("PRAGMA user_version").fetchone()[0]
                tables = {r[0] for r in c.execute("SELECT name FROM sqlite_master WHERE type='table'")}
                if not tables and not app and not version:
                    for sql in SCHEMA.split(";"):
                        if sql.strip():
                            c.execute(sql)
                elif validate_schema(c) != 5:
                    migrate(c, db_path, version)
            if c.execute("PRAGMA journal_mode=WAL").fetchone()[0].lower() != "wal":
                raise ValueError("Database requires WAL support")
            c.execute("PRAGMA synchronous=FULL")
        except BaseException:
            c.close()
            raise

    def close(self):
        self.conn.close()

    def update(self, item, **fields):
        self.update_many([item], fields)

    def update_many(self, items, fields):
        assignments = ",".join(f"{key}=?" for key in fields)
        with self.lock, self.conn:
            self.conn.executemany(f"UPDATE media_items SET {assignments} WHERE id=?",
                                  ((*fields.values(), item) for item in items))

    def all_items(self, group=None):
        with self.lock:
            if group is None:
                return list(self.conn.execute("SELECT * FROM media_items ORDER BY id"))
            return list(self.conn.execute("SELECT * FROM media_items WHERE source_group=? ORDER BY id", (group,)))

    def upsert_videos(self, group, records, *, queue_audio=False):
        with self.lock, self.conn as c:
            for vid, title, path, rel, size, mtime in records:
                key = os.path.normcase(str(slot(group, rel)))
                source = f"{size}:{mtime}"
                c.execute(f"""INSERT INTO media_items(source_group,video_id,title,video_path,video_rel_path,slot,source_fingerprint)
                    VALUES (?,?,?,?,?,?,?) ON CONFLICT(video_path) DO UPDATE SET
                    source_fingerprint=excluded.source_fingerprint, audio_status='pending',
                    asr_status='pending', asr_phase=NULL, asr_task_id=NULL, asr_fingerprint=NULL,
                    audio_fingerprint=NULL, digests=NULL, error=NULL, transcript_id=NULL,
                    transcript_version=NULL, source_sha256=NULL, source_version=NULL,
                    allow_partial_alignment=0, alignment_conflict=0,
                    source_duration_ms=NULL, audio_stream_index=NULL, time_mapping=NULL,
                    audio_sha256=NULL, audio_version=NULL, endpoint_id=NULL, receipt=NULL, writing=NULL
                    WHERE source_fingerprint<>excluded.source_fingerprint AND slot=excluded.slot
                    AND {IDLE_ASR}""",
                          (group, vid, title, path, rel, key, source))
                saved = c.execute("SELECT slot,source_fingerprint FROM media_items WHERE video_path=?", (path,)).fetchone()
                if tuple(saved) != (key, source):
                    raise ValueError("Changed video has an active request or another output name")
                if queue_audio:
                    c.execute(f"""UPDATE media_items SET audio_status='pending'
                                  WHERE video_path=? AND {IDLE_ASR}""", (path,))

    def mark_audio_done(self, item, *, preset, audio_path, duration_sec, media=None, **_):
        fields = dict.fromkeys(MEDIA_FIELDS) if media is None else media
        with self.lock, self.conn:
            row = self.conn.execute("SELECT * FROM media_items WHERE id=?", (item,)).fetchone()
            if (row["asr_task_id"] or row["asr_status"] == "running"
                    or row["asr_phase"] in ("submitting", "submission_unknown")):
                raise ValueError("Cannot replace audio for an active request")
            self.update(item, **CLEAR, **fields, audio_path=str(audio_path), audio_preset=preset,
                        audio_status="done", duration_sec=duration_sec, audio_fingerprint=stamp(audio_path))

    def paths(self, row, root, save_json):
        paths = build_output_paths(root, row["source_group"], row["video_rel_path"], save_json)
        if row["txt_path"] and Path(row["txt_path"]) != paths["txt"]:
            raise ValueError("Use the original output directory for this item")
        folder = paths["txt"].parent
        with self.lock:
            if folder not in self.checked:
                check_folder(folder, root)
                self.checked.add(folder)
            conflict = self.conn.execute("""SELECT id FROM media_items
                WHERE (txt_path=? OR srt_path=? OR json_path=?) AND id<>? LIMIT 1""",
                (str(paths["txt"]), str(paths["srt"]), str(paths.get("json", "")), row["id"])).fetchone()
        if conflict:
            raise ValueError(f"Output owned by item {conflict[0]}")
        return paths


def encode(video, target, preset):
    target.parent.mkdir(parents=True, exist_ok=True)
    tmp = target.with_name(f".{uuid.uuid4().hex}.tmp{target.suffix}")
    options = [AUDIO_PRESETS[preset][1]]
    if preset == "copy":
        options.append("-c:a aac -b:a 128k -movflags +faststart")
    try:
        for flags in options:
            proc = subprocess.run(["ffmpeg", "-nostdin", "-y", "-v", "error", "-i", str(video),
                                   "-vn", *flags.split(), str(tmp)], capture_output=True)
            if not proc.returncode and tmp.stat().st_size:
                os.replace(tmp, target)
                return
        raise RuntimeError(proc.stderr.decode(errors="replace") or "Empty audio")
    finally:
        tmp.unlink(missing_ok=True)


def cmd_extract(args):
    path = Path(args.input).resolve(strict=True)
    base = path if path.is_dir() else path.parent
    files = [path] if path.is_file() else sorted(path.glob("*" if args.no_recursive else "**/*"))
    group = args.group or path.stem
    root = Path(args.audio_dir).resolve()
    records = []
    for file in files:
        if file.suffix.lower() in VIDEO_EXTENSIONS and file.is_file():
            st = file.stat()
            match = BV_PATTERN.search(file.stem)
            records.append((match[1] if match else file.stem, file.stem, str(file),
                            file.relative_to(base).as_posix(), st.st_size, st.st_mtime_ns))
    if not records:
        raise ValueError("No supported video files")
    with contextlib.closing(StateDB(Path(args.db))) as db:
        def target_for(relative):
            stem = root / slot(group, relative)
            return stem.with_name(stem.name + AUDIO_PRESETS[args.preset][0])

        # Match schedule's ID order and count only work, not incremental skips.
        existing = {r["video_path"]: r for r in db.all_items(group)}
        records.sort(key=lambda rec: existing[rec[2]]["id"] if rec[2] in existing else math.inf)
        planned = []
        for record in records:
            _, _, path, rel, size, mtime = record
            old = existing.get(path)
            if (old and not args.overwrite and old["source_fingerprint"] == f"{size}:{mtime}"
                    and old["video_rel_path"] == rel):
                if args.no_retry_failed and old["audio_status"] == "failed":
                    continue
                target = target_for(rel)
                if (old["audio_status"] == "done" and old["audio_preset"] == args.preset
                        and old["audio_path"] == str(target) and target.is_file()
                        and stamp(target) == old["audio_fingerprint"]):
                    check_folder(target.parent, root)
                    continue
            planned.append(record)
            if len(planned) == args.limit:
                break

        # Publish the whole queue before watch can see any of this batch.
        db.upsert_videos(group, planned, queue_audio=True)
        selected = {rec[2] for rec in planned}

        def extract(row):
            video = Path(row["video_path"])
            target = target_for(row["video_rel_path"])
            with db.lock, db.conn:
                updated = db.conn.execute(f"""UPDATE media_items SET audio_status='running', asr_status='pending',
                    asr_task_id=NULL, asr_phase=NULL, digests=NULL, asr_fingerprint=NULL, error=NULL,
                    allow_partial_alignment=0, alignment_conflict=0
                    WHERE id=? AND audio_status='pending' AND {IDLE_ASR}""",
                    (row["id"],))
                if not updated.rowcount:
                    raise ValueError("Verify and reset the active ASR request before re-extracting")
            try:
                check_folder(target.parent, root)
                encode(video, target, args.preset)
                if stamp(video) != row["source_fingerprint"]:
                    raise ValueError("Video changed during extraction")
                db.mark_audio_done(row["id"], preset=args.preset, audio_path=target, duration_sec=probe_duration_sec(target))
            except Exception as exc:
                db.update(row["id"], audio_status="failed", error=str(exc))
                raise
            return True
        rows = [r for r in db.all_items(group) if r["video_path"] in selected]
        try:
            return schedule(iter(rows), extract, args.workers, args.limit, args.stop)
        finally:
            if args.stop.is_set():
                with db.conn as c:
                    c.executemany(f"""UPDATE media_items SET audio_status='failed', error='Extraction cancelled'
                                      WHERE id=? AND audio_status='pending' AND {IDLE_ASR}""",
                                  ((r["id"],) for r in rows))


@dataclass(frozen=True)
class AsrEndpointConfig:
    name: str
    base_url: str
    api_key: str | None
    headers: dict[str, str]
    include_words: bool = False


def resolve_asr_endpoint(*, endpoint=None, url=None, api_key=None, modal_key=None,
                         modal_secret=None, cli_headers=None, include_words=None):
    name = endpoint or ("custom" if url else os.getenv("ASR_ENDPOINT") or "local")
    prefix = "ASR_" if name == "local" else f"ASR_{name.upper().replace('-', '_')}_"
    def env(key):
        return os.getenv(prefix + key, "").strip()
    base = (url or env("BASE_URL")).rstrip("/")
    if urllib.parse.urlsplit(base).scheme not in ("http", "https") or not urllib.parse.urlsplit(base).hostname:
        raise ValueError(f"Set {prefix}BASE_URL or --url")
    use_config = not url or base == env("BASE_URL").rstrip("/")
    headers = json.loads(env("HEADERS") or "{}") if use_config else {}
    if not isinstance(headers, dict) or not all(isinstance(v, str) for v in headers.values()):
        raise ValueError("HEADERS must be a JSON object with string values")
    if use_config:
        api_key = api_key or env("API_KEY")
        if name == "modal" or urllib.parse.urlsplit(base).hostname.endswith(".modal.run"):
            modal_key = modal_key or os.getenv("ASR_MODAL_KEY")
            modal_secret = modal_secret or os.getenv("ASR_MODAL_SECRET")
    if modal_key:
        headers["Modal-Key"] = modal_key
    if modal_secret:
        headers["Modal-Secret"] = modal_secret
    for spec in cli_headers or []:
        key, value = spec.split(":", 1)
        headers[key.strip()] = value.strip()
    headers = {key.title(): value for key, value in headers.items()}
    if urllib.parse.urlsplit(base).hostname.endswith(".modal.run"):
        if not (headers.get("Modal-Key") and headers.get("Modal-Secret")):
            raise ValueError("Missing Modal credentials")
    if include_words is None:
        include_words = use_config and env("INCLUDE_WORDS").lower() in ("true", "yes", "1")
    return AsrEndpointConfig(name, base, api_key, headers, include_words)


def cmd_endpoints(args):
    names = [args.endpoint] if args.endpoint or args.url else sorted(
        {k[4:-9].lower() for k in os.environ if k.startswith("ASR_") and k.endswith("_BASE_URL")}
        - {""} | ({"local"} if os.getenv("ASR_BASE_URL") else set()))
    if not names:
        raise ValueError("No ASR endpoint configured")
    for name in names:
        ep = endpoint_for(args, name)
        print(ep.name, ep.base_url, "words", ep.include_words)
        if args.check:
            print(_http_request("GET", ep.base_url+"/health", api_key=ep.api_key,
                                extra_headers=ep.headers, timeout=args.timeout)[0])
    return 0


def endpoint_for(a, name):
    return resolve_asr_endpoint(endpoint=name, url=a.url, api_key=a.api_key, modal_key=a.modal_key,
                                modal_secret=a.modal_secret, cli_headers=a.header, include_words=a.include_words)


def _encode_multipart(
    fields: dict[str, str],
    file_field: str,
    file_path: Path,
) -> tuple[bytes, str]:
    boundary = f"----AsrPipeline{uuid.uuid4().hex}"
    mime_type = mimetypes.guess_type(str(file_path))[0] or "application/octet-stream"
    parts: list[bytes] = []

    for k, v in fields.items():
        parts.append(
            f"--{boundary}\r\nContent-Disposition: form-data; name=\"{k}\"\r\n\r\n{v}\r\n".encode("utf-8")
        )

    filename = file_path.name.replace('"', "_")
    parts.append(
        (
            f"--{boundary}\r\n"
            f'Content-Disposition: form-data; name="{file_field}"; filename="{filename}"\r\n'
            f"Content-Type: {mime_type}\r\n\r\n"
        ).encode("utf-8")
    )
    parts.append(file_path.read_bytes())
    parts.append(f"\r\n--{boundary}--\r\n".encode("utf-8"))
    body = b"".join(parts)
    return body, f"multipart/form-data; boundary={boundary}"


def _http_request(
    method: str,
    url: str,
    *,
    api_key: str | None = None,
    extra_headers: dict[str, str] | None = None,
    body: bytes | None = None,
    content_type: str | None = None,
    timeout: float = 300.0,
) -> tuple[int, bytes, str]:
    headers: dict[str, str] = {}
    if extra_headers:
        headers.update(extra_headers)
    if api_key:
        headers["Authorization"] = f"Bearer {api_key}"
    if content_type:
        headers["Content-Type"] = content_type
    req = urllib.request.Request(url, data=body, headers=headers, method=method)
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            return resp.status, resp.read(), resp.headers.get("Content-Type", "")
    except urllib.error.HTTPError as e:
        err_body = e.read().decode("utf-8", errors="replace")[:500]
        retry_after = None
        try:
            retry_after = max(0.0, float(e.headers.get("Retry-After", "")))
        except (ValueError, TypeError, AttributeError):
            try:
                retry_after = max(0.0, parsedate_to_datetime(e.headers.get("Retry-After", "")).timestamp() - time.time())
            except (ValueError, TypeError, AttributeError, OverflowError):
                pass
        raise AsrHttpError(e.code, f"HTTP {e.code} {url}: {err_body}", retry_after) from e


def _fmt_srt_time(seconds: float) -> str:
    ms_total = max(0, int(round(seconds * 1000)))
    h, rem = divmod(ms_total, 3_600_000)
    m, rem = divmod(rem, 60_000)
    s, ms = divmod(rem, 1000)
    return f"{h:02d}:{m:02d}:{s:02d},{ms:03d}"


class AsrProtocolError(RuntimeError):
    pass


class AsrHttpError(RuntimeError):
    def __init__(self, status: int, message: str, retry_after: float | None = None) -> None:
        super().__init__(message)
        self.status = status
        self.retry_after = retry_after


class RemoteTaskFailed(RuntimeError):
    pass


def _extract_segments_and_text(payload: Any) -> tuple[str, list[dict[str, Any]]]:
    root = payload
    completed = False
    for _ in range(8):
        if not isinstance(root, dict):
            raise AsrProtocolError("ASR result must be an object")
        status = str(root.get("status", root.get("state", ""))).strip().lower()
        if status in FAIL_ASR_STATUSES or root.get("success") is False:
            raise AsrProtocolError("ASR response reports failure")
        completed = completed or status in DONE_ASR_STATUSES or root.get("success") is True
        nested = next((root[k] for k in ("result", "data", "output") if isinstance(root.get(k), dict)), None)
        if nested is None:
            break
        root = nested
    else:
        raise AsrProtocolError("ASR result has too many nested wrappers")
    segments: list[dict[str, Any]] = []

    def segment(item: Any, word: bool = False) -> dict[str, Any]:
        if not isinstance(item, dict):
            raise AsrProtocolError("ASR segment must be an object")
        start = item.get("start", item.get("start_time"))
        end = item.get("end", item.get("end_time"))
        text = item.get("word", item.get("text", "")) if word else item.get("text", item.get("content", ""))
        if (isinstance(start, bool) or isinstance(end, bool) or not isinstance(start, (int, float))
                or not isinstance(end, (int, float)) or not math.isfinite(start) or not math.isfinite(end)
                or start < 0 or end < start or not isinstance(text, str)):
            raise AsrProtocolError("ASR segment has invalid timestamps or text")
        return {"start": float(start), "end": float(end), "text": text.strip() if not word else text}

    recognized = False
    for key in ("segments", "utterances", "sentences", "chunks"):
        if key in root:
            recognized = True
            if not isinstance(root[key], list):
                raise AsrProtocolError(f"ASR {key} must be a list")
            segments = [segment(item) for item in root[key]]
            segments = [item for item in segments if item["text"]]
            break
    if not segments and "words" in root:
        recognized = True
        if not isinstance(root["words"], list):
            raise AsrProtocolError("ASR words must be a list")
        words = [segment(item, True) for item in root["words"]]
        text_parts: list[str] = []
        start: float | None = None
        end = 0.0
        for word in words:
            if not word["text"]:
                continue
            if start is None:
                start = word["start"]
            text_parts.append(word["text"])
            end = word["end"]
            joined = "".join(text_parts).strip()
            if len(joined) >= 24 or (joined and joined[-1] in "。！？.!?") or end - start >= 6:
                segments.append({"start": start, "end": end, "text": joined})
                text_parts, start = [], None
        if start is not None and text_parts:
            segments.append({"start": start, "end": end, "text": "".join(text_parts).strip()})
    if "text" in root and not isinstance(root["text"], str):
        raise AsrProtocolError("ASR text must be a string")
    text = root.get("text", "").strip()
    if not text and segments:
        text = "\n".join(item["text"] for item in segments)
    if not text and not segments and "text" not in root and not (recognized and completed):
        raise AsrProtocolError("Unrecognized or incomplete ASR result; no explicit speech result")
    return text, segments


def _build_srt(segments: list[dict[str, Any]], fallback_text: str = "", duration_sec: float | None = None) -> str:
    if not segments:
        return f"1\n00:00:00,000 --> 00:00:05,000\n{fallback_text.strip()}\n" if fallback_text.strip() else ""
    return "\n\n".join(f"{i}\n{_fmt_srt_time(s['start'])} --> {_fmt_srt_time(s['end'])}\n{s['text']}"
                       for i, s in enumerate(segments, 1)) + "\n"


class AsrClient:
    """The HTTP contract, error classification and result normalization in one place."""

    def __init__(self, endpoint: AsrEndpointConfig, args: argparse.Namespace, stop: threading.Event,
                 transport: Any = None, wait: Any = None) -> None:
        self.ep = endpoint
        self.args = args
        self.stop = stop
        self.transport = transport or _http_request
        self.wait = wait or stop.wait

    def request(self, method: str, route: str, **kwargs: Any) -> tuple[int, bytes, str]:
        return self.transport(method, self.ep.base_url + route, api_key=self.ep.api_key,
                              extra_headers=self.ep.headers, **kwargs)

    def submit(self, path: Path) -> str:
        created = self.upload(path, "tasks")
        task_id = (created.get("task_id") or created.get("id") or (created.get("data") or {}).get("task_id")) if isinstance(created, dict) else None
        if isinstance(task_id, bool) or not isinstance(task_id, (str, int)) or not str(task_id).strip():
            raise AsrProtocolError("Server did not return a task_id; submission outcome needs manual verification")
        return str(task_id)

    def upload(self, path, route):
        fields = {"return_timestamps": "true"}
        if route == "transcribe":
            fields["response_format"] = "json"
        if self.ep.include_words:
            fields["include_words"] = "true"
        if self.args.language:
            fields["language"] = self.args.language
        body, content_type = _encode_multipart(fields, "file", path)
        _, raw, _ = self.request("POST", "/v1/asr/" + route, body=body, content_type=content_type, timeout=self.args.timeout)
        return json.loads(raw)

    def sync(self, path: Path) -> tuple[str, str, Any]:
        payload = self.upload(path, "transcribe")
        text, segments = _extract_segments_and_text(payload)
        # Both entry points use the same local fallback instead of repeating inference for SRT.
        return text, _build_srt(segments, text), payload

    def poll(self, task_id: str, db: StateDB, item_id: int) -> tuple[str, str, Any]:
        route = "/v1/asr/tasks/" + urllib.parse.quote(task_id, safe="")
        deadline = time.monotonic() + self.args.task_timeout
        errors = 0
        while not self.stop.is_set():
            if time.monotonic() >= deadline:
                raise RuntimeError("Local task wait elapsed; rerun to resume the same task")
            try:
                _, raw, _ = self.request("GET", route, timeout=min(60.0, max(0.1, deadline-time.monotonic())))
                payload = json.loads(raw.decode("utf-8"))
                if not isinstance(payload, dict):
                    raise AsrProtocolError("Task status must be an object")
                errors = 0
            except Exception as exc:
                retryable = isinstance(exc, (TimeoutError, ConnectionError, OSError, urllib.error.URLError)) or (isinstance(exc, AsrHttpError) and (exc.status == 429 or exc.status >= 500))
                if not retryable or errors >= self.args.poll_retries:
                    # Do not attempt the next upload over a broken connection.
                    if isinstance(exc, (ConnectionError, TimeoutError, urllib.error.URLError)):
                        self.stop.set()
                    raise RuntimeError(f"Polling paused: {exc}; task identity retained. A missing/expired task requires explicit reset or overwrite.") from exc
                delay = min(30.0, 2.0 ** errors)
                if isinstance(exc, AsrHttpError) and exc.retry_after is not None:
                    delay = max(delay, exc.retry_after)
                errors += 1
                self.wait(min(delay, max(0.0, deadline-time.monotonic())))
                continue
            status = str(payload.get("status") or payload.get("state") or "running").lower()
            if status in FAIL_ASR_STATUSES or payload.get("success") is False:
                raise RemoteTaskFailed(str(payload.get("error") or payload.get("message") or status))
            if status in DONE_ASR_STATUSES:
                text, segments = _extract_segments_and_text(payload)
                return text, _build_srt(segments, text), payload
            db.update(item_id, progress=payload.get("progress"))
            self.wait(min(max(0.0, self.args.poll_interval), max(0.0, deadline-time.monotonic())))
        raise RuntimeError("Interrupted; remote task retained")

    def delete(self, task_id: str) -> None:
        try:
            self.request("DELETE", "/v1/asr/tasks/" + urllib.parse.quote(task_id, safe=""), timeout=30.0)
        except Exception as exc:
            print(f"[WARN] Remote cleanup failed for {task_id}: {exc}", file=sys.stderr)


def request_fingerprint(row, audio, ep, args, *, submitted=False):
    identity = [row["source_fingerprint"], row["audio_fingerprint"], str(audio),
                row["audio_fingerprint"] if submitted else stamp(audio),
                ep.base_url, args.language, ep.include_words]
    if "allow_partial_alignment" in row.keys() and row["allow_partial_alignment"]:
        identity.append("allow_partial_alignment=true")
    if row["source_sha256"]:
        identity.extend([row["source_sha256"], row["audio_stream_index"], row["audio_sha256"]])
    if row["time_mapping"]:
        mapping = json.loads(row["time_mapping"])
        if not isinstance(mapping, dict):
            raise ValueError("时间映射无效")
        if mapping.get("method") in ("piecewise_pts", "single_gap_pts") or "binding_sha256" in mapping:
            import asr_piecewise
            asr_piecewise.validate(mapping, row)
            if not submitted:
                asr_piecewise.require_enabled()
            identity.append(row["time_mapping"])
    return hashlib.sha256(json.dumps(identity).encode()).hexdigest()


def intact(paths, row):
    if not row["digests"]:
        return False
    expected = json.loads(row["digests"])
    try:
        return set(paths) <= expected.keys() and all(
            not path.is_symlink() and hashlib.sha256(path.read_bytes()).hexdigest() == expected[key]
            for key, path in paths.items())
    except OSError:
        return False


DRAIN = object()


def schedule(rows, worker, capacity, limit, stop):
    pending = set()
    failed = done = 0
    with concurrent.futures.ThreadPoolExecutor(capacity) as pool:
        draining = False
        while pending or not stop.is_set():
            while not draining and not stop.is_set() and len(pending) < capacity and (not limit or done + failed + len(pending) < limit):
                row = next(rows, None)
                if row is None:
                    break
                if row is DRAIN:
                    draining = bool(pending)
                    continue
                pending.add(pool.submit(worker, row))
            if not pending:
                break
            ready, pending = concurrent.futures.wait(pending, return_when=concurrent.futures.FIRST_COMPLETED)
            if not pending:
                draining = False
            for future in ready:
                try:
                    done += bool(future.result())
                except Exception as exc:
                    failed += 1
                    print(f"Failed: {exc}", file=sys.stderr)
    print(f"Completed {done}, failed {failed}")
    return 2 if failed or stop.is_set() else 0


def async_mode(row, args, ep):
    if args.mode != "auto":
        return args.mode == "async"
    if urllib.parse.urlsplit(ep.base_url).hostname.endswith(".modal.run") or {"Modal-Key", "Modal-Secret"} & ep.headers.keys():
        return False
    seconds = row["duration_sec"]
    if seconds is None:
        seconds = probe_duration_sec(Path(row["audio_path"]))
    return seconds > args.async_threshold if seconds is not None else Path(row["audio_path"]).stat().st_size > 3145728


def transcribe(db, client, row, root, slots, *, m5=False):
    a, ep, item = client.args, client.ep, row["id"]
    audio = Path(row["audio_path"])
    paths = db.paths(row, root, a.save_json or bool(row["json_path"]))
    task = row["asr_task_id"]
    if m5:
        import asr_delivery
        endpoint = asr_delivery.endpoint_id(ep.base_url)
        if task and row["endpoint_id"] not in (None,endpoint):
            raise ValueError("Original endpoint required")
    if a.overwrite and (task or row["asr_status"] == "running"
                        or row["asr_phase"] in ("submitting", "submission_unknown")):
        raise ValueError("Cannot overwrite an active or unconfirmed ASR request")
    # M5 can resume a known task without the local upload cache.
    submitted = m5 and bool(task)
    if row["asr_phase"] == "upload_conflict":
        raise ValueError("上传期间文件变化，需核实原任务")
    if m5:
        check_version(Path(row["video_path"]), row["source_version"])
        if not submitted:
            check_version(audio, row["audio_version"])
    if not submitted and (not audio.is_file() or not audio.stat().st_size or
                          (row["audio_fingerprint"] and stamp(audio) != row["audio_fingerprint"])):
        raise ValueError(f"Missing or changed audio: {audio}; run extract")
    if not submitted:
        opt_in = m5 and getattr(client, "allow_partial_alignment", False) is True
        row = dict(row, allow_partial_alignment=int(opt_in), alignment_conflict=0)
    fp = request_fingerprint(row, audio, ep, a, submitted=submitted)
    if not a.overwrite:
        if task and fp != row["asr_fingerprint"]:
            raise ValueError("Active request changed; verify the original request")
        if not task and row["asr_phase"] in ("submitting", "submission_unknown"):
            raise ValueError("Unknown submission outcome; verify the remote task")
        if not row["txt_path"] and not row["asr_fingerprint"] and any(p.exists() for p in paths.values()):
            if all(p.is_file() and not p.is_symlink() for p in paths.values()):
                return False
            raise ValueError("Untracked partial output; verify before overwrite")
        if row["asr_fingerprint"] == fp and row["digests"]:
            if a.save_json and not row["json_path"]:
                raise ValueError("Use --overwrite to obtain JSON")
            if intact(paths, row):
                if row["asr_status"] == "done":
                    return False
                finish(db, item)
                if m5 and task and not a.keep_remote_task:
                    client.delete(task)
                return True
    if client.stop.is_set():
        return False
    claimed = None
    try:
        if not task:
            submit = async_mode(row, a, ep)
            with db.lock, db.conn:
                claimed = db.conn.execute("""UPDATE media_items SET asr_status='running',asr_phase=?,
                    asr_fingerprint=?, asr_task_id=NULL,error=NULL,digests=NULL,progress=0,
                    transcript_id=NULL,transcript_version=NULL,endpoint_id=?,receipt=NULL,writing=NULL,
                    allow_partial_alignment=?,alignment_conflict=0,
                    txt_path=?,srt_path=?,json_path=? WHERE id=? AND audio_status='done'
                    AND audio_fingerprint IS ? AND source_fingerprint IS ?
                    AND source_version IS ? AND audio_version IS ? AND time_mapping IS ?
                    AND asr_task_id IS NULL AND asr_phase IS ? AND asr_status IS ?""",
                    ("submitting" if submit else "sync", fp, endpoint if m5 else None, row["allow_partial_alignment"], str(paths["txt"]), str(paths["srt"]),
                     str(paths["json"]) if "json" in paths else None, item, row["audio_fingerprint"],
                     row["source_fingerprint"], row["source_version"], row["audio_version"], row["time_mapping"],
                     row["asr_phase"], row["asr_status"]))
                if not claimed.rowcount:
                    raise ValueError("Audio changed during selection")
            if submit:
                if m5:
                    try:
                        check_version(Path(row["video_path"]), row["source_version"])
                        check_version(audio, row["audio_version"])
                    except (ValueError, OSError):
                        db.update(item, asr_phase=None)
                        raise
                try:
                    task = client.submit(audio)
                except (urllib.error.URLError, ConnectionError, TimeoutError) as exc:
                    client.stop.set()
                    # A refused connection never sent the request. A timeout or
                    # reset after connecting must retain the unknown outcome.
                    if isinstance(getattr(exc, "reason", exc), ConnectionRefusedError):
                        db.update(item, asr_phase=None)
                    raise
                except AsrHttpError as exc:
                    if not m5 and exc.status == 503 and "ASYNC_TASKS_DISABLED" in str(exc):
                        db.update(item, asr_phase="sync")
                    else:
                        if 400 <= exc.status < 500 and exc.status not in (408, 429):
                            db.update(item, asr_phase=None)
                        raise
        if task:
            if m5 and not submitted:
                try:
                    check_version(Path(row["video_path"]), row["source_version"])
                    check_version(audio, row["audio_version"])
                except (ValueError, OSError):
                    db.update(item, asr_task_id=task, asr_phase="upload_conflict", asr_status="running")
                    raise
            conflict = (row["alignment_conflict"] if submitted else
                        int(m5 and getattr(client, "alignment_conflict", False) is True))
            db.update(item, asr_task_id=task, asr_phase="writing" if m5 and row["asr_phase"]=="writing" else "polling", asr_status="running",
                      endpoint_id=endpoint if m5 else None, alignment_conflict=conflict)
        with slots:
            if client.stop.is_set():
                return False
            result = client.poll(task, db, item) if task else client.sync(audio)
            if m5:
                if row["asr_phase"]=="writing" and not row["receipt"]:
                    from asr_m5 import validate_result
                    legacy = contents(paths,*validate_result(json.loads(result)))
                    expected = json.loads(row["digests"])
                    if any(asr_delivery.digest(data)!=expected[k] for k,data in legacy.items()):
                        raise ValueError("旧版响应无法还原原交付摘要，请核实")
                    for k,data in legacy.items():
                        asr_delivery.atomic(paths[k],data)
                    if not intact(paths,row):
                        raise ValueError("旧版交付不完整")
                    finish(db,item)
                    return True
                asr_delivery.receive(db, item, result)
                if not asr_delivery.resume(db, item, paths, endpoint):
                    raise ValueError("缺少完整暂存响应")
                if not a.keep_remote_task:
                    asr_delivery.cleanup(db, client, item)
                return True
            if request_fingerprint(row, audio, ep, a, submitted=submitted) != fp:
                raise ValueError("Audio changed during request")
            hashes = {k: hashlib.sha256(v).hexdigest() for k, v in contents(paths, *result).items()}
            db.update(item, asr_phase="writing", digests=json.dumps(hashes),
                      json_path=str(paths["json"]) if "json" in paths else None)
            write_transcript(paths, *result)
            finish(db, item)
        if task and not a.keep_remote_task:
            client.delete(task)
        return True
    except Exception as exc:
        if isinstance(exc, RemoteTaskFailed):
            db.update(item, asr_status="failed", asr_task_id=None, asr_phase=None, error=str(exc))
        elif task:
            db.update(item, error=str(exc))
        elif claimed is not None and claimed.rowcount:
            with db.lock, db.conn:
                db.conn.execute("""UPDATE media_items SET asr_status='failed',error=?,
                    asr_phase=CASE WHEN asr_phase='submitting' THEN 'submission_unknown' ELSE asr_phase END
                    WHERE id=? AND asr_fingerprint=?""", (str(exc), item, fp))
        raise


def finish(db, item):
    with db.lock, db.conn:
        row = db.conn.execute("SELECT * FROM media_items WHERE id=?", (item,)).fetchone()
        db.update(item, asr_status="done", asr_task_id=None, asr_phase=None, error=None, progress=100,
                  published=publication(row))


def cmd_transcribe(a):
    root = Path(a.output_dir).resolve()
    stop = a.stop
    if (a.poll_retries < 0 or a.prefetch < 0 or a.timeout <= 0 or a.task_timeout <= 0
            or a.watch_interval <= 0 or a.poll_interval < 0
            or any(not math.isfinite(v) for v in vars(a).values() if isinstance(v, float))):
        raise ValueError("Invalid timeout, retry count or prefetch")
    client = AsrClient(endpoint_for(a, a.endpoint), a, stop)
    ids = set(map(int, a.ids.split(","))) if a.ids else None
    slots = threading.Semaphore(a.concurrency)
    with contextlib.closing(StateDB(Path(a.db))) as db:
        def candidates():
            seen = {}
            while not stop.is_set():
                waiting = submitted = False
                for row in db.all_items(a.group):
                    item = row["id"]
                    if ids and item not in ids:
                        continue
                    if row["audio_status"] in ("pending", "running"):
                        seen.pop(item, None)
                        waiting = True
                    if row["audio_status"] != "done" or (row["asr_status"] == "failed" and a.no_retry_failed and not a.overwrite):
                        continue
                    version = (row["source_fingerprint"], row["audio_path"], row["audio_fingerprint"])
                    if seen.get(item) == version:
                        continue
                    seen[item] = version
                    submitted = True
                    yield row
                if not a.watch:
                    break
                if submitted:
                    # Drain before checking for rows committed during the last batch.
                    yield DRAIN
                elif waiting:
                    stop.wait(a.watch_interval)
                else:
                    break
        return schedule(candidates(), lambda r: transcribe(db, client, r, root, slots),
                        a.concurrency + a.prefetch, a.limit, stop)


def reconcile(db, a):
    root = Path(a.output_dir).resolve()
    conflicts = 0
    repairs = []
    for r in db.all_items(a.group):
        try:
            paths = db.paths(r, root, True)
        except ValueError as exc:
            print(exc)
            conflicts += 1
            continue
        if not r["json_path"]:
            paths.pop("json")
        video = Path(r["video_path"])
        audio = Path(r["audio_path"] or "")
        meta = dict(r)
        if meta.get("receipt") or meta.get("transcript_version"):
            # Only the library CLI understands registered receipts and group transactions.
            if r["asr_status"]!="done" or not intact(paths,r):
                print("conflict", r["id"], "use asr --offline to recover this delivery")
                conflicts+=1
            continue
        source_changed = video.is_file() and (
            stamp(video) != r["source_fingerprint"] or
            (meta.get("source_version") and file_version(video) != r["source_version"]))
        invalid_audio = r["audio_status"] == "done" and (
            not audio.is_file() or not audio.stat().st_size
            or (r["audio_fingerprint"] and stamp(audio) != r["audio_fingerprint"]))
        # M5 intentionally discards the upload cache after verified delivery.
        if invalid_audio and not source_changed and meta.get("published") and meta.get("source_sha256"):
            if r["asr_status"] == "done" and intact(paths, r):
                continue
        if source_changed or invalid_audio:
            fields = dict(CLEAR, **dict.fromkeys(MEDIA_FIELDS), audio_status="pending", audio_fingerprint=None)
        elif r["digests"] and intact(paths, r):
            if r["asr_status"] == "done":
                continue
            fields = dict(asr_status="done", asr_phase=None, asr_task_id=None, error=None, progress=100,
                          published=publication(r))
        elif r["asr_status"] == "done":
            fields = CLEAR
        else:
            continue
        if fields["asr_status"] == "pending" and (
                r["asr_status"] == "running" or r["asr_task_id"] is not None
                or r["asr_phase"] in ("submitting", "submission_unknown")):
            print("conflict", r["id"], "ASR request preserved; verify before reset or overwrite")
            conflicts += 1
            continue
        if a.apply:
            repairs.append((r, fields))
        else:
            print("plan", r["id"], fields["asr_status"])

    # Keep filesystem checks outside the write transaction. Only repair unchanged rows.
    with db.lock, db.conn as c:
        if repairs:
            c.execute("BEGIN IMMEDIATE")
        for row, fields in repairs:
            if c.execute("SELECT * FROM media_items WHERE id=?", (row["id"],)).fetchone() != row:
                print("conflict", row["id"], "record changed during scan")
                conflicts += 1
                continue
            assignments = ",".join(f"{key}=?" for key in fields)
            c.execute(f"UPDATE media_items SET {assignments} WHERE id=?", (*fields.values(), row["id"]))
            print("apply", row["id"], fields["asr_status"])
    return 2 if conflicts else 0


def manage(a):
    readonly = a.command in ("status", "list") or (a.command == "reconcile" and not a.apply)
    with contextlib.closing(StateDB(Path(a.db), readonly=readonly)) as db:
        if a.command == "reconcile":
            return reconcile(db, a)
        params = [a.group] if a.group else []
        where = " WHERE source_group=?" if params else " WHERE 1"
        if a.command == "reset":
            fields = dict(CLEAR)
            if a.stage == "audio":
                fields.update(audio_status="pending", audio_fingerprint=None, audio_version=None,
                              audio_sha256=None, time_mapping=None)
            status = a.status.split(",")
            sql = "UPDATE media_items SET " + ",".join(k+"=?" for k in fields) + where
            sql += f" AND {a.stage}_status IN ({','.join('?' for _ in status)}) AND {IDLE_ASR}"
            sql += " AND receipt IS NULL AND writing IS NULL AND NOT EXISTS (SELECT 1 FROM cleanup WHERE item=media_items.id)"
            with db.conn:
                print("Reset", db.conn.execute(sql, (*fields.values(), *params, *status)).rowcount)
            return 0
        if a.command == "status":
            sql = "SELECT source_group,audio_status,asr_status,count(*) AS total FROM media_items" + where
            result = {"groups": [dict(r) for r in db.conn.execute(sql+" GROUP BY 1,2,3", params)],
                      "errors": [dict(r) for r in db.conn.execute("SELECT id,error FROM media_items"+where+
                                  " AND error IS NOT NULL ORDER BY id DESC LIMIT ?", [*params, a.errors])]}
        else:
            for key in ("audio_status", "asr_status"):
                if getattr(a, key):
                    where += " AND "+key+"=?"
                    params.append(getattr(a, key))
            sql = "SELECT * FROM media_items"+where+" ORDER BY id LIMIT ?"
            result = [dict(r) for r in db.conn.execute(sql, [*params, a.limit])]
        print(json.dumps(result, ensure_ascii=False, indent=None if a.json else 2))
        return 0


@contextlib.contextmanager
def stage_lock(db, stage):
    """One writer per stage, released by the OS even on process death."""
    path = Path(db).resolve()
    path.parent.mkdir(parents=True, exist_ok=True)
    lock_path = path.with_name(path.name + "." + stage + ".lock")
    if (lock_path.is_symlink() or lock_path.resolve() != lock_path
            or (lock_path.exists() and lock_path.stat().st_nlink != 1)):
        raise ValueError("Unsafe stage lock")
    with lock_path.open("a+b") as handle:
        try:
            if os.name == "nt":
                import msvcrt
                msvcrt.locking(handle.fileno(), msvcrt.LK_NBLCK, 1)
            else:
                import fcntl
                fcntl.flock(handle, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except OSError as exc:
            raise RuntimeError(f"Cannot acquire {stage} lock for {path}") from exc
        yield


def dispatch(args):
    if args.command == "endpoints":
        return cmd_endpoints(args)
    with contextlib.ExitStack() as stack:
        if args.command == "reset" or (args.command == "reconcile" and args.apply):
            for stage in ("extract", "transcribe"):
                stack.enter_context(stage_lock(args.db, stage))
        if args.command in ("extract", "transcribe"):
            stack.enter_context(stage_lock(args.db, args.command))
            if threading.current_thread() is threading.main_thread():
                for sig in (signal.SIGINT, signal.SIGTERM):
                    previous = signal.signal(sig, lambda *_: args.stop.set())
                    stack.callback(signal.signal, sig, previous)
            return cmd_extract(args) if args.command == "extract" else cmd_transcribe(args)
        return manage(args)


def build_parser():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.set_defaults(func=dispatch, stop=threading.Event())
    parser.add_argument("--db", default=DEFAULT_DB_PATH)
    sub = parser.add_subparsers(dest="command", required=True)
    commands = {}
    for name in ("extract", "transcribe", "endpoints", "reconcile", "status", "list", "reset"):
        cmd = commands[name] = sub.add_parser(name)
        if name != "endpoints":
            cmd.add_argument("--group")
        if name in ("extract", "transcribe"):
            cmd.add_argument("--limit", type=positive)
            cmd.add_argument("--overwrite", action="store_true")
            cmd.add_argument("--no-retry-failed", action="store_true")
        if name in ("endpoints", "transcribe"):
            for flag in ("endpoint", "url", "api-key", "modal-key", "modal-secret"):
                cmd.add_argument("--"+flag)
            cmd.add_argument("--header", action="append")
            cmd.add_argument("--include-words", action=argparse.BooleanOptionalAction)
            cmd.add_argument("--timeout", type=float, default=300)
        if name in ("transcribe", "reconcile"):
            cmd.add_argument("--output-dir", default=DEFAULT_TRANSCRIPT_DIR)
        if name in ("status", "list"):
            cmd.add_argument("--json", action="store_true")
    ext = commands["extract"]
    ext.add_argument("input")
    ext.add_argument("--audio-dir", default=DEFAULT_AUDIO_DIR)
    ext.add_argument("--preset", choices=AUDIO_PRESETS, default="asr-mp3")
    ext.add_argument("--workers", type=positive, default=8)
    ext.add_argument("--no-recursive", action="store_true")
    tr = commands["transcribe"]
    tr.add_argument("--concurrency", type=positive, default=8)
    tr.add_argument("--ids")
    tr.add_argument("--language")
    tr.add_argument("--mode", choices=["auto", "sync", "async"], default="auto")
    tr.add_argument("--prefetch", type=int, default=1)
    tr.add_argument("--poll-retries", type=int, default=3)
    tr.add_argument("--save-json", action="store_true",
                    help="Save raw JSON. Overwrites also refresh previously tracked JSON.")
    for flag in ("watch", "keep-remote-task"):
        tr.add_argument("--"+flag, action="store_true")
    for flag, value in [("async-threshold", 150), ("task-timeout", 7200), ("poll-interval", 3), ("watch-interval", 5)]:
        tr.add_argument("--"+flag, type=float, default=value)
    commands["endpoints"].add_argument("--check", action="store_true")
    commands["reconcile"].add_argument("--apply", action="store_true")
    commands["status"].add_argument("--errors", type=int, default=10)
    commands["list"].add_argument("--limit", type=positive, default=50)
    commands["list"].add_argument("--audio-status")
    commands["list"].add_argument("--asr-status")
    commands["reset"].add_argument("--stage", choices=["audio", "asr"], required=True)
    commands["reset"].add_argument("--status", default="failed,running")
    return parser


def positive(value):
    if int(value) < 1:
        raise argparse.ArgumentTypeError("Expected a positive integer")
    return int(value)


def main():
    env = REPO_ROOT / ".env"
    if env.is_file():
        for line in env.read_text(encoding="utf-8-sig").splitlines():
            key, sep, value = line.partition("=")
            if sep and key.strip().startswith("ASR_"):
                os.environ.setdefault(key.strip(), value.strip().strip("'\""))
    args = build_parser().parse_args()
    try:
        return args.func(args)
    except (ValueError, RuntimeError, sqlite3.Error, OSError) as exc:
        print(exc, file=sys.stderr)
        return 1


if __name__ == "__main__":
    sys.exit(main())
