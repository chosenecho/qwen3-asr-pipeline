"""Version 1 of the bounded MP4/AAC clock. No inference or file mutation."""

import hashlib
import itertools
import json
import re
import struct
import subprocess
from bisect import bisect_left, bisect_right
from decimal import Decimal, InvalidOperation
from fractions import Fraction
from pathlib import Path

# Only gates new submissions. Profile checks and frozen mappings still apply.
ACCEPT_NEW = True

RATE = 48000
SIZE = 1024
METHOD = "piecewise_pts"
SINGLE = "single_gap_pts"
PROFILE = {
    "codec_name": "aac",
    "profile": "LC",
    "sample_rate": "48000",
    "channels": 2,
    "time_base": "1/48000",
    "start_pts": 0,
}


def check(ok, message="分段时间映射证据冲突"):
    if not ok:
        raise ValueError(message)


def require_enabled():
    check(ACCEPT_NEW, "音轨时间轴跳变，当前版本暂停新增分段映射任务，保留待核")


def _boxes(file, start, end):
    """Only index immediate children. Never read mdat or allocate per sample."""
    while start < end:
        file.seek(start)
        size, name = struct.unpack(">I4s", file.read(8))
        header = 8
        if size == 1:
            (size,) = struct.unpack(">Q", file.read(8))
            header = 16
        check(header <= size <= end - start)
        yield name, (start + header, start + size)
        start += size


def _audio_table(file, size):
    def child(parent, name):
        (box,) = (b for tag, b in _boxes(file, *parent) if tag == name)
        return box

    def read(box, length):
        a, b = box
        check(a + length <= b)
        file.seek(a)
        return file.read(length)

    movie = child((0, size), b"moov")
    mvhd = read(child(movie, b"mvhd"), 20)
    check(mvhd[0] == 0 and int.from_bytes(mvhd[12:16], "big") == 1000)
    audio = []
    for tag, track in _boxes(file, *movie):
        if tag == b"trak":
            media = child(track, b"mdia")
            if read(child(media, b"hdlr"), 12)[8:] == b"soun":
                audio.append((track, media))
    ((track, media),) = audio
    edit = child(child(track, b"edts"), b"elst")
    check(edit[1] - edit[0] == 20)
    flags, count, ms, origin, speed = struct.unpack(">5I", read(edit, 20))
    check((flags, count, origin, speed) == (0, 1, 0, 65536))
    table = child(child(media, b"minf"), b"stbl")
    stts = child(table, b"stts")
    length = stts[1] - stts[0]
    check(8 <= length <= 8 + 22 * 8)
    data = read(stts, length)
    check(struct.unpack(">II", data[:8]) == (0, (length - 8) // 8))
    runs = list(struct.iter_unpack(">II", data[8:]))
    check(runs[:3] == [(1, 1024), (1, 1016), (1, 2616)])
    return ms, runs


def candidate(path, info):
    """Cheap metadata prefilter. Non-candidates still face normal continuity checks."""
    track = info.tracks[0]
    if (
        len(info.tracks) != 1
        or path.suffix.lower() not in {".mp4", ".m4a"}
        or not info.container["format_name"].startswith("mov,")
        or any(track.get(k) != v for k, v in PROFILE.items())
    ):
        return None
    try:
        with path.open("rb") as file:
            return _audio_table(file, path.stat().st_size)
    except (ValueError, struct.error):
        return None


def _jumps(anchors, count):
    check(type(count) is int and 4 <= count <= 1350000)
    check(isinstance(anchors, list) and 4 <= len(anchors) <= 11)
    check(anchors[:3] == [[0, 0, 0], [2, 2048, 2040], [3, 3072, 4656]])
    changes = []
    previous = -1
    offset = 0
    major = []
    for anchor in anchors:
        check(
            isinstance(anchor, list)
            and len(anchor) == 3
            and all(type(v) is int for v in anchor)
        )
        i, n, p = anchor
        check(previous < i < count and n == i * SIZE and -8 <= p - n <= 6720)
        delta = p - n - offset
        if i > 3:
            if delta in (1008, 1024, 1032, 1048):
                check(i - previous > 2)
                major.append(i)
            else:
                check(
                    (delta, i - previous, changes[-1]) in [(8, 1, 1008), (-8, 2, 1048)]
                )
        changes.append(delta)
        previous, offset = i, p - n
    # Only the observed paired micro-adjustments have playback evidence.
    for i, delta in enumerate(changes):
        if delta in (1008, 1048):
            check(
                changes[i + 1 : i + 2] == ([8] if delta == 1008 else [-8]),
                "未配对的时间轴微调",
            )
    gaps = [b - a for a, b in itertools.pairwise(major)]
    check(len(gaps) == len(set(gaps)), "音轨存在周期性跳变")
    return changes


def scan(lines, profile, track):
    """Check stts, packet payloads and decoded samples together in one ffprobe pass."""
    edit, runs = profile
    frame_hash, payload = hashlib.sha256(), hashlib.sha256()
    anchors = []
    i = pts = 0
    for repeat, duration in runs:
        check(0 < repeat <= 1350000 - i and 0 < duration <= 2**32 - 1)
        for _ in range(repeat):
            packet = next(lines, b"").strip().split(b",")
            frame = next(lines, b"").strip().split(b",")
            expected = [str(pts).encode(), str(duration).encode()]
            check(
                len(packet) == 4
                and packet[:3] == [b"packet", *expected]
                and re.fullmatch(rb"SHA256:[0-9a-f]{64}", packet[3])
                and frame == [b"frame", *expected, b"1024"],
                f"音轨包或帧不匹配，第 {i} 帧，预期 PTS {pts}，实际 {frame[1:2]}",
            )
            if not anchors or pts - i * SIZE != anchors[-1][2] - anchors[-1][1]:
                anchors.append([i, i * SIZE, pts])
                check(
                    len(anchors) <= 11
                    and -8 <= pts - i * SIZE <= 6720
                    and (
                        i <= 3
                        or pts - i * SIZE - (anchors[-2][2] - anchors[-2][1])
                        in (-8, 8, 1008, 1024, 1032, 1048)
                    ),
                    f"音轨时间轴跳变，第 {i} 帧 PTS {pts}，预期 {i * SIZE + anchors[-2][2] - anchors[-2][1] if i else 0}",
                )
            check(pts < 2**32, "音频 PTS 超界")
            frame_hash.update(struct.pack(">4I", i, pts, SIZE, duration))
            payload.update(packet[3])
            i += 1
            pts += duration
    check(
        next(lines, None) is None
        and str(i) == track["nb_frames"]
        and pts == track["duration_ts"],
        "音频帧序列截断或时长不符",
    )
    return {
        "anchors": anchors,
        "changes": _jumps(anchors, i),
        "frames": i,
        "samples": i * SIZE,
        "sample_rate": RATE,
        "first": 0,
        "last_duration": runs[-1][1],
        "end_pts": pts,
        "edit_ms": edit,
        "sequence_sha256": frame_hash.hexdigest(),
        "payload_sha256": payload.hexdigest(),
    }


def seal(mapping, row):
    identity = [
        row[k]
        for k in (
            "source_version",
            "source_sha256",
            "audio_stream_index",
            "source_duration_ms",
            "audio_version",
            "audio_sha256",
        )
    ]
    data = {k: v for k, v in mapping.items() if k != "binding_sha256"}
    return hashlib.sha256(
        json.dumps([data, identity], sort_keys=True, allow_nan=False).encode()
    ).hexdigest()


def validate(mapping, row):
    try:
        _validate(mapping, row)
    except (
        KeyError,
        IndexError,
        AttributeError,
        TypeError,
        InvalidOperation,
        OverflowError,
    ) as exc:
        raise ValueError("分段时钟证据缺失或无效") from exc


def continuous_pcm(path):
    """Count actual decoded mono frames, without filling PTS gaps or buffering the file."""
    cmd = [
        "ffmpeg",
        "-nostdin",
        "-v",
        "error",
        "-xerror",
        "-i",
        str(path),
        "-map",
        "0:a:0",
        "-ac",
        "1",
        "-ar",
        "16000",
        "-f",
        "s16le",
        "-",
    ]
    with subprocess.Popen(cmd, stdout=subprocess.PIPE) as proc:
        size = sum(len(b) for b in iter(lambda: proc.stdout.read(1048576), b""))
        check(proc.wait() == 0 and size > 0 and size % 2 == 0, "无法核实连续 PCM 时钟")
    return dict(rate=16000, channels=1, frames=size // 2, mode="continuous_s16le")


def _single(m, row):
    """One forward edit in an otherwise sample-exact, directly uploaded AAC stream."""
    check(
        m["version"] == 1
        and "offset_sec" not in m
        and m["mode"] == row["audio_preset"] == "original"
    )
    check(seal(m, row) == m["binding_sha256"], "单间隙时间映射绑定不符")
    check(
        row["audio_version"] == row["source_version"]
        and row["audio_sha256"] == row["source_sha256"]
        and re.fullmatch("[0-9a-f]{64}", row["source_sha256"])
        and Path(row["video_path"]).suffix.lower() == ".m4a"
    )
    (t,) = m["tracks"]
    c, f, pcm = m["container"], m["frames"], m["pcm"]
    rate = int(t["sample_rate"])
    check(
        t["codec_name"] == "aac"
        and t["profile"] == "LC"
        and t["index"] == row["audio_stream_index"]
        and 0 < rate == f["sample_rate"]
        and t["time_base"] == f"1/{rate}"
        and c["format_name"].startswith("mov,")
        and t["start_pts"] == f["first"] == 0
        and Decimal(t["start_time"]) == Decimal(c["start_time"]) == 0
    )
    zero, (i, n, pts) = f["anchors"]
    count = f["frames"]
    check(
        zero == [0, 0, 0]
        and all(type(v) is int for v in (i, n, pts, count))
        and 0 < i <= count - 2
        and n == i * SIZE
        and pts > n
        and f["last_duration"] == SIZE
    )
    samples = count * SIZE
    end = samples + pts - n
    check(
        f["samples"] == samples
        and f["end_pts"] == t["duration_ts"] == end
        and abs(Decimal(c["duration"]) * rate - end) <= Decimal(rate) / 2000000
        and round(Decimal(c["duration"]) * 1000) == row["source_duration_ms"]
    )
    check(
        pcm["rate"] == 16000
        and pcm["channels"] == 1
        and pcm["mode"] == "continuous_s16le"
        and type(pcm["frames"]) is int
        and abs(pcm["frames"] * rate - samples * 16000) < rate,
        "连续解码采样数与音轨冲突",
    )


def _validate(m, row):
    if m["method"] == SINGLE:
        return _single(m, row)
    check(
        m["method"] == METHOD
        and type(m["version"]) is int
        and m["version"] == 1
        and "offset_sec" not in m
        and m["mode"] == row["audio_preset"] == "copy"
    )
    check(
        Path(row["video_path"]).suffix.lower() == ".mp4"
        and Path(row["audio_path"]).suffix.lower() == ".m4a"
    )
    check(
        all(
            isinstance(row[k], str) and row[k]
            for k in ("source_version", "audio_version")
        )
    )
    check(
        all(
            re.fullmatch("[0-9a-f]{64}", row[k])
            for k in ("source_sha256", "audio_sha256")
        )
    )
    check(seal(m, row) == m["binding_sha256"], "分段时间映射绑定不符")
    (track,) = m["tracks"]
    upload = m["upload"]
    f = m["frames"]
    check(f == upload["frames"] and f["changes"] == _jumps(f["anchors"], f["frames"]))
    check(track["index"] == row["audio_stream_index"] and upload["track"]["index"] == 0)
    check(
        track["extradata_hash"] == upload["track"]["extradata_hash"]
        and re.fullmatch("SHA256:[0-9a-f]{64}", track["extradata_hash"])
    )
    check(
        all(
            re.fullmatch("[0-9a-f]{64}", f[k])
            for k in ("sequence_sha256", "payload_sha256")
        )
    )
    samples = f["frames"] * SIZE
    _, n, p = f["anchors"][-1]
    end = samples + p - n - 16
    check(
        f["first"] == 0
        and f["sample_rate"] == RATE
        and f["samples"] == samples
        and f["last_duration"] == 1008
        and f["end_pts"] == end
        and f["edit_ms"] == (end + 47) // 48
    )
    for t, c in [(track, m["container"]), (upload["track"], upload["container"])]:
        check(
            all(t[k] == v for k, v in PROFILE.items())
            and t["nb_frames"] == str(f["frames"])
            and t["duration_ts"] == end
            and Decimal(t["start_time"]) == 0
            and c["format_name"].startswith("mov,")
            and Decimal(c["start_time"]) == 0
            and abs(Decimal(c["duration"]) * RATE - end) <= Decimal("0.024")
        )
    check(
        round(Decimal(m["container"]["duration"]) * 1000) == row["source_duration_ms"]
    )
    check(
        m["pcm"] == pcm_profile(samples)
        and all(
            m["tools"][k].startswith(k + " version ") for k in ("ffmpeg", "ffprobe")
        )
    )


def pcm_profile(samples):
    return {
        "rate": 16000,
        "channels": 1,
        "first": 0,
        "frames": (samples + 1) // 3,
        "mode": "continuous_s16le",
    }


class Projection:
    """Operate in exact 48 kHz sample coordinates until the single ms rounding."""

    def __init__(self, mapping):
        frames = mapping["frames"]
        self.rate = frames["sample_rate"] if mapping.get("method") == SINGLE else RATE
        self.cuts = [n for _, n, p in frames["anchors"]]
        self.shifts = [p - n for _, n, p in frames["anchors"]]
        self.limit = frames["samples"] - (SIZE - frames["last_duration"])
        self.end = frames["end_pts"]

    def span(self, item):
        a, b = (Fraction(str(item[k])) * self.rate for k in ("start", "end"))
        check(0 <= a <= b <= self.limit, "端点进入未经证实的末帧或超出解码范围")
        x = a + self.shifts[bisect_right(self.cuts, a) - 1]
        y = x if a == b else b + self.shifts[bisect_left(self.cuts, b) - 1]
        check(0 <= x <= y <= self.end, "跳点映射后端点逆序或越界")
        return x, y
