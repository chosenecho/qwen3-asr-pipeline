"""Prepare one M5 upload without changing the source or loading it into RAM."""

import hashlib
import json
import math
import os
import subprocess
import sys
import time
import uuid
from dataclasses import dataclass
from decimal import Decimal
from fractions import Fraction
from pathlib import Path

import asr_piecewise as pw
from asr_pipeline import AUDIO_EXTENSIONS, check_version, file_version, stamp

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


@dataclass(frozen=True)
class Media:
    container: dict
    tracks: list[dict]
    seconds: float

    @property
    def codec(self):
        return self.tracks[0]["codec_name"]


@dataclass(frozen=True)
class Prepared:
    path: Path
    preset: str
    seconds: float
    evidence: dict


def probe(path):
    result = subprocess.run(
        [
            "ffprobe",
            "-v",
            "error",
            "-select_streams",
            "a",
            "-show_entries",
            (
                "stream=index,codec_name,duration,start_time,time_base,sample_rate,"
                "channels,profile,start_pts,duration_ts,nb_frames,extradata_hash:"
                "format=format_name,start_time,duration"
            ),
            "-show_data_hash",
            "sha256",
            "-of",
            "json",
            str(path),
        ],
        capture_output=True,
        timeout=30,
        check=True,
    )
    info = json.loads(result.stdout)
    if result.stderr or not info.get("streams"):
        raise ValueError("未找到音轨")
    tracks = info["streams"]
    container = info.get("format", {})
    for value in (tracks[0].get("duration"), container.get("duration")):
        if value not in (None, "N/A"):
            seconds = float(value)
            if math.isfinite(seconds) and seconds > 0:
                if seconds > MAX_SECONDS:
                    raise ValueError("时长超过 M5 的 8 小时上限")
                return Media(container, tracks, seconds)
    raise ValueError("无法确认音频时长")


def _large_digest(fh, size, name):
    """Report long scans without another reader or an extra pass over the file."""
    hasher = hashlib.sha256()
    buffer = memoryview(bytearray(1024 * 1024))
    read = 0
    next_report = time.monotonic() + 2
    while count := fh.readinto(buffer):
        hasher.update(buffer[:count])
        read += count
        now = time.monotonic()
        if now >= next_report:
            print(
                f"{name}  SHA-256 {read / size:.0%}  {read:,}/{size:,} 字节",
                file=sys.stderr,
                flush=True,
            )
            next_report = now + 2
    if read != size:
        raise ValueError("摘要读取长度与媒体大小不符")
    return hasher.hexdigest()


def digest(path, version):
    check_version(path, version)
    with path.open("rb") as fh:
        if not os.path.samestat(os.fstat(fh.fileno()), path.stat()):
            raise ValueError("文件打开期间发生变化")
        size = os.fstat(fh.fileno()).st_size
        if size >= 256 * 1024**2:
            result = _large_digest(fh, size, path.name)
        else:
            result = hashlib.file_digest(fh, "sha256").hexdigest()
    check_version(path, version)
    return result


def frame_clock(path, track, profile=None, *, single_gap=False):
    """Stream timestamps without retaining a potentially hours-long frame list."""
    rate = int(track.get("sample_rate", 0))
    tick = Fraction(track.get("time_base", "0"))
    if rate <= 0 or not 0 < tick <= 0.01:
        raise ValueError("无法确认采样率或音轨时间基")
    # Integer PTS, with one tick of quantization between endpoints.
    scale = tick.numerator * rate
    started = time.monotonic()
    first = None
    count = samples = 0
    max_error = 0.0
    gap = None
    uniform = True
    cmd = [
        "ffprobe",
        "-v",
        "error",
        "-select_streams",
        "a:0",
        "-show_frames",
        "-show_entries",
        # FFprobe 4.x exposes AVFrame PTS as pkt_pts. Unknown fields are omitted.
        "frame=pts,pts_time,pkt_pts,pkt_pts_time,nb_samples",
        "-of",
        "csv=p=0",
        str(path),
    ]
    if profile:
        cmd = cmd[: cmd.index("-show_entries")] + [
            "-show_packets",
            "-show_data_hash",
            "sha256",
            "-show_entries",
            "frame=pts,duration,nb_samples:packet=pts,duration,data_hash",
            "-of",
            "csv",
            str(path),
        ]
    with subprocess.Popen(
        cmd, stdout=subprocess.PIPE, stderr=subprocess.STDOUT
    ) as proc:
        try:
            if profile:
                result = pw.scan(iter(proc.stdout), profile, track)
                if proc.wait():
                    raise ValueError("分段音轨探测失败")
                return result
            for line in proc.stdout:
                if not line.strip():
                    continue
                fields = line.split(b",")
                if len(fields) != 3:
                    raise ValueError("无法读取音频帧时间")
                pts, size = int(fields[0]), int(fields[2])
                if size <= 0:
                    raise ValueError("无效音频帧")
                if first is None:
                    first = pts
                    # Container start_time is printed to six places. Compare
                    # origins at that same precision, but never detect jumps
                    # by subtracting rounded seconds.
                    first_time = float(fields[1])
                    if not math.isfinite(first_time):
                        raise ValueError("无效音频起点")
                uniform = uniform and size == pw.SIZE
                shift = gap[2] - gap[1] if gap else 0
                difference = abs(
                    (pts - first) * scale - (samples + shift) * tick.denominator
                )
                if single_gap and (difference > scale or (gap and difference)):
                    if (
                        not uniform
                        or gap
                        or first != 0
                        or max_error
                        or pts <= samples
                        or tick != Fraction(1, rate)
                    ):
                        raise ValueError("音轨时间轴跳变或漂移，无法验证单一正向间隙")
                    gap = [count, samples, pts]
                    difference = 0
                error = difference / (rate * tick.denominator)
                if difference > scale:
                    raise ValueError(
                        f"音轨时间轴跳变或漂移，第 {count} 帧偏差 {error:.6f} 秒"
                    )
                max_error = max(max_error, error)
                samples += size
                count += 1
        except BaseException:
            proc.kill()
            raise
        if proc.wait() or not samples:
            raise ValueError("音轨时间轴探测失败")
    if gap:
        if not uniform or count < gap[0] + 2:
            raise ValueError("跳点后缺少连续帧证据")
        return dict(
            first=first,
            frames=count,
            samples=samples,
            sample_rate=rate,
            anchors=[[0, 0, 0], gap],
            last_duration=pw.SIZE,
            end_pts=samples + gap[2] - gap[1],
        )
    return {
        "first": first_time,
        "samples": samples,
        "frames": count,
        "sample_rate": rate,
        "max_error_sec": max_error,
        "probe_sec": time.monotonic() - started,
    }


def timeline(path, info):
    container, track = info.container, info.tracks[0]
    fmt = container.get("format_name", "").split(",")[0]
    evidence = {"container": container, "tracks": info.tracks}
    # Elementary and PCM audio have no independent video clock. In particular
    # MP3 priming is removed by the decoder, not an offset in player time.
    if fmt in {"wav", "flac", "mp3", "aac"}:
        evidence.update(method="audio", offset_sec="0")
        return evidence, info.seconds
    if fmt not in {"matroska", "mov", "ogg", "avi", "mpegts", "flv", "asf"}:
        raise ValueError("无法核实容器的播放器时间轴")
    origin = float(container.get("start_time", "nan"))
    if not math.isfinite(origin) or origin < 0:
        raise ValueError("无法核实播放器零点（负起点或缺失）")
    profile = (
        pw.candidate(path, info)
        if path.suffix.lower() == ".mp4" and origin == 0
        else None
    )
    if profile:
        pw.require_enabled()
    direct_aac = (
        len(info.tracks) == 1
        and path.suffix.lower() == ".m4a"
        and fmt == "mov"
        and origin == 0
        and track.get("codec_name") == "aac"
        and track.get("profile") == "LC"
        and track.get("time_base") == f"1/{track.get('sample_rate')}"
    )
    frames = frame_clock(path, track, profile, single_gap=direct_aac)
    if direct_aac and "anchors" in frames:
        pw.require_enabled()
        evidence.update(
            method=pw.SINGLE, version=1, frames=frames, pcm=pw.continuous_pcm(path)
        )
        return evidence, frames["samples"] / frames["sample_rate"]
    if profile:
        tools = {
            name: subprocess.check_output([name, "-version"], timeout=10)
            .splitlines()[0]
            .decode()
            for name in ("ffprobe", "ffmpeg")
        }
        evidence.update(
            method=pw.METHOD,
            version=1,
            frames=frames,
            tools=tools,
            pcm=pw.pcm_profile(frames["samples"]),
        )
        return evidence, frames["samples"] / pw.RATE
    delta = Decimal(str(frames["first"])) - Decimal(str(origin))
    if delta < 0:
        raise ValueError("音轨早于播放器零点")
    evidence.update(method="pts", offset_sec=str(delta), frames=frames)
    return evidence, frames["samples"] / frames["sample_rate"]


def milliseconds(seconds, offset_sec="0"):
    return round((Decimal(str(seconds)) + Decimal(offset_sec)) * 1000)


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


def extract(source, cache, item, info, seconds, segmented=None):
    cache.mkdir(parents=True, exist_ok=True)
    codec = info.codec
    modes = ["copy", "flac"] if codec in COPY else ["flac"]
    if segmented:
        modes = ["copy"]
    for mode in modes:
        suffix = COPY[codec] if mode == "copy" else ".flac"
        # Remuxing Matroska AAC into MP4 can manufacture padding when FFmpeg
        # rescales the original millisecond packet timestamps.
        if (
            mode == "copy"
            and codec == "aac"
            and "matroska" in info.container["format_name"]
        ):
            suffix = ".mka"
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
                if mode == "copy" and not segmented:
                    continue
                raise ValueError(
                    run.stderr.decode(errors="replace")[-500:] or "音频转换失败"
                )
            if not 0 < tmp.stat().st_size <= MAX_BYTES:
                if mode == "copy" and not segmented:
                    continue
                raise ValueError("转换后音频为空或超过 M5 的 500 MiB 上限")
            try:
                upload = probe(tmp)
                if len(upload.tracks) != 1:
                    raise ValueError("上传文件必须只有一条音轨")
                if mode == "copy":
                    profile = pw.candidate(tmp, upload) if segmented else None
                    if segmented and not profile:
                        raise ValueError("复制后缺少可核实的分段时间表")
                    clock = frame_clock(tmp, upload.tracks[0], profile)
                    if segmented and clock != segmented:
                        raise ValueError("复制后音频帧或载荷与原件不符")
                    actual = clock["samples"] / clock["sample_rate"]
                else:
                    clock = None
                    actual = upload.seconds
                if abs(actual - seconds) > 1 / 16000 + 0.000001:
                    raise ValueError("提取后有效音频采样时长与源音轨不符")
            except (ValueError, subprocess.CalledProcessError):
                if mode == "copy" and not segmented:
                    continue
                raise
            os.replace(tmp, target)
            return (
                target,
                mode,
                actual,
                {
                    "container": upload.container,
                    "track": upload.tracks[0],
                    "frames": clock,
                },
            )
        finally:
            tmp.unlink(missing_ok=True)
    raise ValueError("音频提取失败")


def prepare(row, cache):
    source = Path(row["video_path"])
    version = file_version(source)
    if stamp(source) != row["source_fingerprint"]:
        raise ValueError("扫描后源文件有变化，请重新运行")
    if row["asr_task_id"]:
        check_version(source, row["source_version"])
        return None
    original = digest(source, version)
    cached = cached_path(row, cache)
    if (
        cached
        and row["audio_status"] == "done"
        and row["source_version"] == version
        and row["source_sha256"] == original
        and row["time_mapping"]
        and row["audio_version"] == file_version(cached)
        and 0 < cached.stat().st_size <= MAX_BYTES
        and digest(cached, row["audio_version"]) == row["audio_sha256"]
    ):
        check_version(source, version)
        mapping = json.loads(row["time_mapping"])
        if not isinstance(mapping, dict):
            raise ValueError("缓存时间映射无效")
        if mapping.get("method") in (pw.METHOD, pw.SINGLE):
            pw.validate(mapping, row)
            pw.require_enabled()
        elif (
            mapping.get("method") not in ("audio", "pts") or "binding_sha256" in mapping
        ):
            raise ValueError("未知缓存映射")
        return None

    info = probe(source)
    duration = float(info.container.get("duration", "nan"))
    if not math.isfinite(duration) or duration <= 0:
        raise ValueError("无法核实原始媒体时长")
    mapping, seconds = timeline(source, info)
    check_version(source, version)
    direct = (
        len(info.tracks) == 1
        and source.suffix.lower() in AUDIO_EXTENSIONS
        and source.stat().st_size <= MAX_BYTES
    )
    if mapping["method"] == pw.SINGLE and not direct:
        raise ValueError("单间隙音频必须原件直传")
    if direct:
        audio, preset = source, "original"
        audio_sha, audio_version = original, version
    else:
        audio, preset, seconds, mapping["upload"] = extract(
            source,
            cache,
            row["id"],
            info,
            seconds,
            mapping["frames"] if mapping["method"] == pw.METHOD else None,
        )
        check_version(source, version)
        audio_version = file_version(audio)
        audio_sha = digest(audio, audio_version)
    check_version(source, version)
    mapping["mode"] = preset
    evidence = {
        "source_version": version,
        "source_sha256": original,
        "source_duration_ms": milliseconds(duration),
        "audio_stream_index": info.tracks[0]["index"],
        "audio_sha256": audio_sha,
        "audio_version": audio_version,
    }
    if mapping["method"] in (pw.METHOD, pw.SINGLE):
        bound = dict(row, **evidence, audio_path=str(audio), audio_preset=preset)
        mapping["binding_sha256"] = pw.seal(mapping, bound)
        pw.validate(mapping, bound)
    evidence["time_mapping"] = json.dumps(
        mapping, separators=(",", ":"), allow_nan=False
    )
    return Prepared(audio, preset, seconds, evidence)
