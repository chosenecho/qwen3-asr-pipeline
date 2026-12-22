"""Prepare one M5 upload without changing the source or loading it into RAM."""

import json
import math
import os
import subprocess
import uuid
from pathlib import Path

from asr_pipeline import AUDIO_EXTENSIONS, stamp

MAX_BYTES = 500 * 1024**2
MAX_SECONDS = 8 * 3600
COPY = {
    "aac": ".m4a",
    "alac": ".m4a",
    "mp3": ".mp3",
    "opus": ".mka",
    "vorbis": ".ogg",
    "flac": ".flac",
}


def probe(path):
    result = subprocess.run(
        [
            "ffprobe",
            "-v",
            "error",
            "-select_streams",
            "a:0",
            "-show_entries",
            "stream=codec_name,duration:format=duration",
            "-of",
            "json",
            str(path),
        ],
        capture_output=True,
        timeout=30,
        check=True,
    )
    info = json.loads(result.stdout)
    if not info.get("streams"):
        raise ValueError("未找到音轨")
    track = info["streams"][0]
    for value in (track.get("duration"), info.get("format", {}).get("duration")):
        if value not in (None, "N/A"):
            seconds = float(value)
            if math.isfinite(seconds) and seconds > 0:
                if seconds > MAX_SECONDS:
                    raise ValueError("时长超过 M5 的 8 小时上限")
                return track["codec_name"], seconds
    raise ValueError("无法确认音频时长")


def cached_path(row, cache):
    if not row["audio_path"] or row["audio_preset"] == "original":
        return None
    path = Path(row["audio_path"])
    if (
        path.parent == cache
        and path.stem == str(row["id"])
        and path.suffix in AUDIO_EXTENSIONS | {".mka"}
        and not path.is_symlink()
        and path.is_file()
        and stamp(path) == row["audio_fingerprint"]
    ):
        return path
    return None


def extract(source, cache, item, codec, seconds):
    cache.mkdir(parents=True, exist_ok=True)
    modes = ["copy", "flac"] if codec in COPY else ["flac"]
    for mode in modes:
        suffix = COPY[codec] if mode == "copy" else ".flac"
        target = cache / f"{item}{suffix}"
        if target.is_symlink():
            raise ValueError("缓存不能是链接")
        tmp = cache / f".{uuid.uuid4().hex}{suffix}"
        options = (
            ["-c:a", "copy"]
            if mode == "copy"
            else ["-ar", "16000", "-ac", "1", "-c:a", "flac", "-sample_fmt", "s16"]
        )
        try:
            run = subprocess.run(
                [
                    "ffmpeg",
                    "-nostdin",
                    "-v",
                    "error",
                    "-xerror",
                    "-i",
                    str(source),
                    "-map",
                    "0:a:0",
                    "-map_metadata",
                    "-1",
                    "-map_chapters",
                    "-1",
                    *options,
                    "-fs",
                    str(MAX_BYTES + 1),
                    str(tmp),
                ],
                capture_output=True,
                check=False,
            )
            if run.returncode:
                if mode == "copy":
                    continue
                raise ValueError(
                    run.stderr.decode(errors="replace")[-500:] or "音频转换失败"
                )
            if not 0 < tmp.stat().st_size <= MAX_BYTES:
                if mode == "copy":
                    continue
                raise ValueError("转换后音频为空或超过 M5 的 500 MiB 上限")
            try:
                _, actual = probe(tmp)
                if abs(actual - seconds) > 1:
                    raise ValueError("提取后音频时长与源文件不符")
            except (ValueError, subprocess.CalledProcessError):
                if mode == "copy":
                    continue
                raise
            os.replace(tmp, target)
            return target, mode, actual
        finally:
            tmp.unlink(missing_ok=True)
    raise ValueError("音频提取失败")


def prepare(row, cache):
    source = Path(row["video_path"])
    if stamp(source) != row["source_fingerprint"]:
        raise ValueError("扫描后源文件有变化，请重新运行")
    if row["asr_task_id"]:
        return None
    cached = cached_path(row, cache)
    if (
        cached
        and row["audio_status"] == "done"
        and 0 < cached.stat().st_size <= MAX_BYTES
    ):
        probe(cached)
        return None
    codec, seconds = probe(source)
    if source.suffix.lower() in AUDIO_EXTENSIONS and source.stat().st_size <= MAX_BYTES:
        return source, "original", seconds
    return extract(source, cache, row["id"], codec, seconds)
