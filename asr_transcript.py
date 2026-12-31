"""Offline M5 -> Transcript v1 (full) or v2 (partial). No filesystem writes, HTTP or ID allocation.

The caller supplies a verified P1 media record and a stable transcript ID.
The online writer calls this converter after durable registration of the raw bytes.
"""

import hashlib
import json
import logging
import math
import re
from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation
from fractions import Fraction
from itertools import pairwise
from pathlib import Path, PureWindowsPath

import asr_piecewise as pw
from asr_media import milliseconds

VERSION = "1.0.0"
PARTIAL_VERSION = "2.0.0"
GAP = "ALIGNMENT_OUT_OF_BOUNDS"
log = logging.getLogger(__name__)
LANGUAGES = dict(
    zip(
        "chinese english cantonese arabic german french spanish portuguese indonesian italian korean russian thai vietnamese japanese turkish hindi malay dutch swedish danish finnish polish czech filipino persian greek hungarian macedonian romanian".split(),
        "zh en yue ar de fr es pt id it ko ru th vi ja tr hi ms nl sv da fi pl cs fil fa el hu mk ro".split(),
        strict=True,
    )
)
LANGUAGES.update(mandarin="zh", cmn="zh", mul="mul", und="und")


def schema_path(version=VERSION):
    require(version in (VERSION, PARTIAL_VERSION), "不支持的转录格式版本")
    path = Path(__file__).with_name("schemas") / f"transcript.v{version[0]}.schema.json"
    if path.is_file():
        return path
    import asr_schemas

    return Path(asr_schemas.__file__).with_name(path.name)


def require(ok, reason):
    if not ok:
        raise ValueError(reason)


def label(v):
    return isinstance(v, str) and bool(v.strip())


def index(v):
    return type(v) is int and v >= 0


def numeric(v):
    return type(v) in (int, float, Decimal) and 0 <= v < math.inf


def _object(pairs):
    data = dict(pairs)
    require(len(data) == len(pairs), "JSON 字段重复")
    return data


def _invalid(n):
    raise ValueError(f"非有限数值 {n}")


def parse(raw):
    return json.loads(raw, object_pairs_hook=_object, parse_constant=_invalid)


def lf(s):
    require(isinstance(s, str), "正文类型无效")
    return s.replace("\r\n", "\n").replace("\r", "\n")


def language(value):
    if not label(value):
        return "und"
    key = value.strip().casefold().replace("_", "-")
    if key in LANGUAGES:
        return LANGUAGES[key]
    primary = key.split("-")[0]
    if primary in LANGUAGES.values() and re.fullmatch(
        r"[a-z]{2,3}(?:-[a-z]{2,4})*", key
    ):
        return primary
    return "und"


def _public(v):
    return (
        label(v) and bool(re.fullmatch(r"[\w.+-]+(?:/[\w.+-]+)?", v)) and ".." not in v
    )


def _parameter(key, v):
    if key in ("do_sample", "dual_alignment"):
        return type(v) is bool
    if key in ("sample_rate", "max_new_tokens"):
        return index(v) and v > 0
    if key in ("alignment_shift_ms", "chunk_search_expand_sec", "chunk_target_sec"):
        return numeric(v) and (key != "chunk_target_sec" or v > 0)
    return isinstance(v, str) and v in {
        "language_mode": ("auto", "forced"),
        "dtype": ("float16", "float32", "bfloat16"),
        "chunk_strategy": ("energy", "vad"),
    }.get(key, ())


def _recognition(task, result, notes):
    completed = task.get("completed_at")
    require(numeric(completed), "缺少有效完成时间")
    try:
        date = (
            datetime.fromtimestamp(float(completed), timezone.utc)
            .isoformat()
            .replace("+00:00", "Z")
        )
    except (OverflowError, OSError) as exc:
        raise ValueError("完成时间越界") from exc
    require(_public(result.get("model")), "缺少公开模型名称")
    info = dict(
        model=result["model"],
        created_at=date,
        language=language(result.get("language")),
    )
    for key in ("aligner", "model_revision", "engine_version"):
        v = result.get(key)
        if v is not None:
            if _public(v) and (key == "aligner" or "/" not in v):
                info[key] = v
            else:
                notes.append({"ignored": key})
    params = result.get("parameters")
    if params is not None:
        filtered = (
            {
                k: float(v) if isinstance(v, Decimal) else v
                for k, v in params.items()
                if _parameter(k, v)
            }
            if isinstance(params, dict)
            else {}
        )
        if filtered:
            info["parameters"] = filtered
        if not filtered or len(filtered) != len(params):
            notes.append({"ignored": "parameters"})
    for key, check in (
        ("api_version", label),
        ("language", label),
        ("aligner_revision", _public),
        ("inference_stats", lambda v: isinstance(v, dict)),
    ):
        if result.get(key) is not None and not check(result[key]):
            notes.append({"ignored": key})
    caps = result.get("capabilities")
    if caps is not None and not isinstance(caps, dict):
        notes.append({"ignored": "capabilities"})
    if isinstance(caps, dict):
        for cap, fields in (
            ("detected_language", ("language",)),
            ("model_provenance", ("model_revision", "aligner_revision")),
            ("inference_stats", ("inference_stats",)),
        ):
            if cap in caps and type(caps[cap]) is not bool:
                notes.append({"ignored": "capabilities." + cap})
            elif caps.get(cap) is True:
                for key in fields:
                    if result.get(key) is None:
                        notes.append({"missing": key})
    return info


def _check_clock(clock, duration, notes, mapping=None, chunks=None, *, partial=False):
    """Compare the optional decoded clock without applying a second offset."""
    strict = mapping is not None or partial
    if clock is None and not strict:
        return
    if not isinstance(clock, dict) or not (
        index(clock.get("sample_rate"))
        and index(clock.get("frames"))
        and isinstance(clock.get("chunk_ends"), list)
        and all(index(end) for end in clock["chunk_ends"])
    ):
        require(not strict, "需要当次有效解码时钟")
        notes.append({"ignored": "audio_clock"})
        return
    rate, frames, ends = clock["sample_rate"], clock["frames"], clock["chunk_ends"]
    require(
        rate == 16000
        and ends
        and ends[0] > 0
        and ends[-1] == frames
        and all(a < b for a, b in pairwise(ends))
        and abs(Decimal(frames) / rate - Decimal(str(duration))) <= Decimal("0.0005"),
        "解码帧时钟与切片或上传时长冲突",
    )

    if strict:
        require(
            (mapping is None or frames == mapping["pcm"]["frames"])
            and Decimal(str(duration)) == Decimal(str(round(frames / rate, 3)))
            and (chunks is None or len(ends) == chunks)
            and isinstance(clock.get("end_adjustments"), list),
            "分段解码时钟与上传帧数或切片冲突",
        )
        previous = -1
        for edit in clock["end_adjustments"]:
            require(
                isinstance(edit, dict)
                and index(edit.get("chunk"))
                and index(edit.get("word"))
                and numeric(edit.get("local_end_sec")),
                "无效末词校正",
            )
            i = edit["chunk"]
            require(previous < i < len(ends), "末词校正切片冲突")
            length = Decimal(ends[i] - (ends[i - 1] if i else 0)) / rate
            require(
                length
                < Decimal(str(edit["local_end_sec"]))
                <= length + Decimal("0.040000001"),
                "末词校正越界",
            )
            previous = i


def _source(row):
    require(
        row.get("asr_phase")
        not in ("upload_conflict", "submission_unknown", "submitting"),
        "请求归属未确认",
    )
    path = row.get("video_path")
    require(label(path), "缺少原件文件名")
    source = dict(
        filename=PureWindowsPath(path).name,
        sha256=row.get("source_sha256"),
        duration_ms=row.get("source_duration_ms"),
        audio_stream_index=row.get("audio_stream_index"),
    )
    _validate_source(source)
    stamp = row.get("source_version")
    if label(stamp) and stamp.split(":")[0].isdecimal():
        source["size_bytes"] = int(stamp.split(":")[0])
    relative = row.get("video_rel_path")
    if label(relative):
        rel = PureWindowsPath(relative)
        require(
            not rel.anchor and ".." not in rel.parts and rel.name == source["filename"],
            "源相对路径冲突",
        )
        source["relative_path"] = rel.as_posix()
    clock = row.get("time_mapping")
    if isinstance(clock, str):
        clock = parse(clock)
    require(isinstance(clock, dict), "缺少时间映射证据")
    tracks = clock.get("tracks")
    require(
        isinstance(tracks, list)
        and tracks
        and isinstance(tracks[0], dict)
        and index(tracks[0].get("index"))
        and tracks[0]["index"] == source["audio_stream_index"],
        "选轨证据冲突",
    )
    require(
        (
            clock.get("mode") in ("original", "copy", "flac")
            or (
                clock.get("mode") == "archive_mp3"
                and not row.get("endpoint_id")
                and len(tracks) == 1
                and clock.get("method") == "pts"
            )
        )
        and (len(tracks) == 1 or clock["mode"] != "original"),
        "未知提取方式或多轨直传",
    )
    container = clock.get("container")
    require(isinstance(container, dict), "缺少原容器信息")
    if clock.get("method") in (pw.METHOD, pw.SINGLE):
        pw.validate(clock, row)
        return source, None, clock
    require("binding_sha256" not in clock, "时间映射方法冲突")
    try:
        offset = Decimal(str(clock.get("offset_sec")))
        duration = Decimal(str(container.get("duration")))
        require(
            offset.is_finite()
            and offset >= 0
            and duration.is_finite()
            and duration > 0
            and milliseconds(duration) == source["duration_ms"]
            and offset <= duration,
            "无效时间映射",
        )
        if clock.get("method") == "audio":
            require(
                offset == 0
                and container.get("format_name") in ("wav", "aac", "flac", "mp3"),
                "原生音频时间轴未知",
            )
        else:
            frames = clock.get("frames")
            require(
                clock.get("method") == "pts"
                and isinstance(frames, dict)
                and all(
                    index(frames.get(k)) and frames[k] > 0
                    for k in ("frames", "samples", "sample_rate")
                )
                and numeric(frames.get("first"))
                and numeric(frames.get("max_error_sec")),
                "缺少连续帧证据",
            )
            tick = Fraction(tracks[0].get("time_base", "0"))
            origin = Decimal(str(container.get("start_time")))
            require(
                0 < tick <= 0.01
                and frames["max_error_sec"] <= float(tick) + 0.000001
                and origin >= 0
                and Decimal(str(frames["first"])) - origin == offset,
                "时间轴不连续或偏移冲突",
            )
    except (InvalidOperation, ZeroDivisionError, TypeError, OverflowError) as exc:
        raise ValueError("无法核实媒体时钟") from exc
    return source, offset, None


def _complete_matches(text, items):
    """Exact ordered matches from both ends, in Unicode code points."""
    result = []
    pos = 0
    for w in items:
        i = text.find(w["text"], pos)
        if i < 0:
            return None
        pos = i + len(w["text"])
        result.append((i, pos))
    pos = len(text)
    for j in reversed(range(len(items))):
        i = text.rfind(items[j]["text"], 0, pos)
        if i < 0:
            return None
        if result[j][0] != i:
            result[j] = None
        pos = i
    return result


def _matches(text, items):
    """Resolve ordered spans without assigning a non-literal source slice."""
    complete = _complete_matches(text, items)
    if complete is not None:
        return complete

    # If the aligner's entire character stream is accounted for, a token
    # spanning punctuation still occupies its place in the sequence. Never
    # publish a discontiguous slice or use normalization to rewrite text.
    positions = [i for i, c in enumerate(text) if c.isalnum() or c == "'"]
    if "".join(text[i] for i in positions) == "".join(w["text"] for w in items):
        spans = []
        offset = 0
        for item in items:
            start = positions[offset]
            offset += len(item["text"])
            end = positions[offset - 1] + 1
            spans.append((start, end) if text[start:end] == item["text"] else None)
        return spans

    # No full match. Prefix scores count whole words, never partial characters.
    # Bound exceptional input costs. Unresolved positions are optional.
    size = len(text)
    result = [None] * len(items)
    if size * len(items) > 1_000_000:
        return result
    prefix = [[0] * (size + 1)]
    for item in items:
        token = item["text"]
        prev = prefix[-1]
        row = prev.copy()
        for end in range(1, size + 1):
            row[end] = max(row[end], row[end - 1])
            if text.endswith(token, 0, end):
                row[end] = max(row[end], prev[end - len(token)] + 1)
        prefix.append(row)

    # For each word, test whether an optimal solution can skip it or use
    # another occurrence. Suffix scores only need the next row.
    best = prefix.pop()[-1]
    suffix = [0] * (size + 1)
    for i in reversed(range(len(items))):
        token = items[i]["text"]
        before = prefix.pop()
        row = suffix.copy()
        optional = False
        spans = []
        for start in range(size, -1, -1):
            if before[start] + suffix[start] == best:
                optional = True
            if start < size:
                row[start] = max(row[start], row[start + 1])
            if text.startswith(token, start):
                end = start + len(token)
                score = 1 + suffix[end]
                row[start] = max(row[start], score)
                if before[start] + score == best:
                    spans.append((start, end))
        if not optional and len(spans) == 1:
            result[i] = spans[0]
        suffix = row
    return result


def _ranges(items, limit, segments=False, *, partial=False):
    require(isinstance(items, list), "缺少片段或词表")
    last = 0
    out = []
    for i, item in enumerate(items):
        require(isinstance(item, dict) and label(item.get("text")), "无效片段或词")
        a, b = item.get("start"), item.get("end")
        if "alignment_error" in item:
            require(
                partial
                and segments
                and item["alignment_error"] == GAP
                and "start" in item
                and "end" in item
                and a is None
                and b is None
                and item.get("words") == [],
                "无效降级段",
            )
        else:
            require(
                numeric(a) and numeric(b) and last <= a <= b <= limit,
                "时间无效、逆序或越界",
            )
            last = a
        if segments:
            require(index(item.get("id")) and item["id"] == i, "片段编号不连续")
            item = {**item, "text": lf(item["text"])}
        else:
            item = dict(text=item["text"], start=a, end=b)
        out.append(item)
    return out


def _owners(segs, words, backwards=False):
    """Find the earliest or latest complete partition respecting time and text."""
    owners = []
    it = iter(reversed(segs) if backwards else segs)
    seg = None
    for w in reversed(words) if backwards else words:
        while True:
            if seg is None:
                seg = next(it, None)
                require(seg is not None, "无法恢复词归属")
                pos = len(seg["text"]) if backwards else 0
            if seg["start"] <= w["start"] <= w["end"] <= seg["end"]:
                found = (
                    seg["text"].rfind(w["text"], 0, pos)
                    if backwards
                    else seg["text"].find(w["text"], pos)
                )
                if found >= 0:
                    owners.append(seg["id"])
                    pos = found if backwards else found + len(w["text"])
                    break
            seg = None
    return owners[::-1] if backwards else owners


def _partition(text, segs, words, limit, notes, *, strict=False):
    cursor = 0
    for seg in segs:
        start = text.find(seg["text"], cursor)
        require(start >= 0 and not text[cursor:start].strip(), "无法匹配片段正文")
        cursor = start + len(seg["text"])
        seg.update(char_start=start, char_end=cursor)
        if seg.get("words") is not None:
            seg["words"] = _ranges(seg["words"], limit)
    require(not text[cursor:].strip(), "正文未完整覆盖")
    if strict:
        require(
            all(isinstance(s.get("words"), list) for s in segs)
            and [w for s in segs for w in s["words"]] == words,
            "协商结果的两级词表必须完整一致",
        )
        return segs
    if any(s.get("words") is None for s in segs):
        # Without nested ownership evidence, require a unique monotone match.
        owners = _owners(segs, words)
        require(owners == _owners(segs, words, True), "无法唯一恢复缺失词表")
        j = 0
        for seg in segs:
            first = j
            while j < len(words) and owners[j] == seg["id"]:
                j += 1
            if seg.get("words") is None:
                seg["words"] = words[first:j]
            else:
                require(seg["words"] == words[first:j], "内嵌词表冲突")
        require(j == len(words), "存在未归属词")
        notes.append({"recovered": "nested_words"})
    if [w for s in segs for w in s["words"]] == words:
        return segs

    # A repair needs one authoritative occurrence, matching time, and
    # adjacent dotted fragments that together spell exactly that unit.
    repaired = []
    i = j = 0
    while i < len(segs):
        seg = segs[i]
        nested = seg["words"]
        require(words[j : j + len(nested)] == nested, "内嵌词表与原词序冲突")
        j += len(nested)
        start = i
        i += 1
        if len(nested) == 1 and words[j : j + 1] != nested:
            while i < len(segs) and segs[i]["words"] == nested:
                i += 1
        if i > start + 1:
            group = segs[start:i]
            w = nested[0]
            require(
                all(
                    re.fullmatch(r"[A-Za-z0-9]+\.", s["text"])
                    and (s["start"], s["end"]) == (w["start"], w["end"])
                    for s in group
                )
                and "".join(s["text"][:-1] for s in group) == w["text"]
                and all(
                    a["char_end"] == b["char_start"] for a, b in zip(group, group[1:])
                ),
                "跨片段重复归属证据不足",
            )
            seg = {**seg, "char_end": group[-1]["char_end"]}
            seg["text"] = text[seg["char_start"] : seg["char_end"]]
            notes.append(
                {
                    "repair": "punctuation_split",
                    "old": [[s["id"], s["char_start"], s["char_end"]] for s in group],
                    "new": [len(repaired), seg["char_start"], seg["char_end"]],
                    "word": j - 1,
                }
            )
        repaired.append(seg)
    require(j == len(words), "未完整覆盖顶层词表")
    return repaired


def _quality(words):
    counts = {
        "unmapped_word_count": sum(w["char_start"] is None for w in words),
        "zero_duration_word_count": sum(w["start_ms"] == w["end_ms"] for w in words),
    }
    warnings = [
        {"code": code, "count": counts[k]}
        for k, code in (
            ("unmapped_word_count", "UNMAPPED_WORDS"),
            ("zero_duration_word_count", "ZERO_DURATION_WORDS"),
        )
        if counts[k]
    ]
    return {**counts, "warnings": warnings}


def _alignment_mode(task, result, row):
    requested = bool(row.get("allow_partial_alignment"))
    require(
        not row.get("alignment_conflict")
        and task.get("allow_partial_alignment", False) is requested,
        "对齐请求与任务回显不符",
    )
    if not requested:
        require("alignment_status" not in result, "未协商的对齐响应")
        return False
    caps = result.get("capabilities")
    require(
        task.get("include_words") is True
        and task.get("return_timestamps") is True
        and task.get("progress") == 1
        and task.get("total_chunks", 0) > 0
        and result.get("api_version") == "5.2"
        and isinstance(caps, dict)
        and caps.get("partial_alignment") is True
        and result.get("alignment_status") in ("full", "partial"),
        "对齐协商或完成证据不完整",
    )
    return result["alignment_status"] == "partial"


def _check_chunks(segments, clock=None):
    """A gap is the sole segment of its original chunk, never a timed cue."""
    previous = -1
    gaps = set()
    counts = {}
    for s in segments:
        i = s.get("chunk")
        require(index(i) and i >= previous and i not in gaps, "降级切片归属冲突")
        if clock:
            ends = clock["chunk_ends"]
            require(i < len(ends), "切片编号超界")
            count = len(s["words"])
        else:
            count = s["word_end"] - s["word_start"]
        if "alignment_error" in s:
            require(
                s["alignment_error"] == GAP and i != previous and count == 0,
                "降级段必须独占切片且无词",
            )
            gaps.add(i)
        else:
            require(count > 0, "正常片段缺词")
            counts[i] = counts.get(i, 0) + count
            if clock:
                # Match M5's millisecond serialization of PCM boundaries.
                begin = ends[i - 1] if i else 0
                lo, hi = (Decimal(str(round(f / 16000, 3))) for f in (begin, ends[i]))
                require(
                    lo <= Decimal(str(s["start"])) <= Decimal(str(s["end"])) <= hi,
                    "片段超出所属切片",
                )
        previous = i
    require(gaps and counts, "部分对齐需要同时包含正常片和降级片")
    if clock:
        for edit in clock["end_adjustments"]:
            require(counts.get(edit["chunk"]) == edit["word"] + 1, "末词校正归属冲突")
    return len(gaps)


def convert(raw, row, *, transcript_id, diagnostics=None, _legacy_positions=False):
    """Convert an unmodified M5 response bound by saved task ID or archive digest."""
    row = dict(row)
    task = (
        json.loads(
            raw, object_pairs_hook=_object, parse_constant=_invalid, parse_float=Decimal
        )
        if isinstance(raw, (bytes, str))
        else raw
    )
    require(isinstance(task, dict), "无效任务")
    task_id = task.get("task_id")
    require(
        label(task_id) or (task_id is None and not row.get("asr_task_id")), "无效任务"
    )
    if row.get("asr_task_id"):
        require(row["asr_task_id"] == task_id, "任务 ID 不匹配")
    else:
        hashes = row.get("digests")
        if isinstance(hashes, str):
            hashes = parse(hashes)
        require(
            isinstance(raw, bytes)
            and isinstance(hashes, dict)
            and hashlib.sha256(raw).hexdigest() == hashes.get("json"),
            "无法核实归档归属",
        )
    require(
        label(transcript_id)
        and transcript_id != task_id
        and row.get("transcript_id") in (None, transcript_id),
        "转录 ID 无效或冲突",
    )
    require(
        task.get("status") == "completed"
        and not task.get("error")
        and task.get("include_words", True) is True
        and task.get("return_timestamps", True) is True,
        "未正常完成带词时间戳的转录",
    )
    if "total_chunks" in task:
        require(
            index(task["total_chunks"])
            and index(task.get("completed_chunks"))
            and task["total_chunks"] == task["completed_chunks"],
            "切片不完整",
        )
    if "progress" in task:
        require(numeric(task["progress"]) and task["progress"] == 1, "任务进度不完整")
    result = task.get("result")
    require(
        isinstance(result, dict)
        and not result.get("error")
        and not any(d.get("truncated") for d in (task, result)),
        "转录缺失或截断",
    )
    partial = _alignment_mode(task, result, row)
    notes = [] if diagnostics is None else diagnostics
    source, offset, mapping = _source(row)
    info = _recognition(task, result, notes)
    text = lf(result.get("text"))
    limit = result.get("duration_sec")
    require(numeric(limit) and limit > 0, "缺少解码时长")
    _check_clock(
        result.get("audio_clock"),
        limit,
        notes,
        mapping,
        task.get("total_chunks"),
        partial=partial,
    )
    if mapping is None:
        require(
            milliseconds(limit, offset) <= source["duration_ms"] + 1,
            "解码音频超出原件时间轴",
        )
    else:
        limit = Decimal(mapping["pcm"]["frames"]) / 16000
    segments = _ranges(result.get("segments"), limit, True, partial=partial)
    words = _ranges(result.get("words"), limit)
    require(
        (text == "" and not segments and not words)
        or (text.strip() and segments and words),
        "静音状态或时间戳不完整",
    )
    segments = _partition(
        text,
        segments,
        words,
        limit,
        notes,
        strict=bool(row.get("allow_partial_alignment")),
    )
    if partial:
        gap_count = _check_chunks(segments, result["audio_clock"])
        stats = result.get("inference_stats")
        accepted = stats.get("accepted") if isinstance(stats, dict) else None
        if isinstance(accepted, dict):
            for key, expected in (
                ("unaligned_clips", gap_count),
                ("speech_clips", len({s["chunk"] for s in segments})),
            ):
                require(
                    index(accepted.get(key)) and accepted[key] == expected,
                    "文件统计与对齐切片数量冲突",
                )
    elif row.get("allow_partial_alignment"):
        require(
            all(s["words"] and "chunk" not in s for s in segments),
            "完整对齐响应缺词或切片标记冲突",
        )
    require(
        all(
            s["start"] <= w["start"] <= w["end"] <= s["end"]
            for s in segments
            for w in s["words"]
        ),
        "词时间与片段归属冲突",
    )

    projection = pw.Projection(mapping) if mapping else None
    last_segment = last_word = 0

    def times(item, owner=None):
        nonlocal last_segment, last_word
        if projection is None:
            return {k + "_ms": milliseconds(item[k], offset) for k in ("start", "end")}
        a, b = projection.span(item)
        if owner is None:
            require(last_segment <= a, "分段映射后字幕逆序")
            last_segment = a
            item["bounds"] = a, b
        else:
            lo, hi = owner["bounds"]
            require(last_word <= a and lo <= a <= b <= hi, "分段映射后词逆序或归属冲突")
            last_word = a
        return {
            "start_ms": round(a * 1000 / projection.rate),
            "end_ms": round(b * 1000 / projection.rate),
        }

    out = dict(
        schema_version=VERSION,
        id=transcript_id,
        source=source,
        recognition=info,
        text=text,
        segments=[],
        words=[],
    )
    if partial:
        out.update(schema_version=PARTIAL_VERSION, alignment_status="partial")
    for i, s in enumerate(segments):
        if "alignment_error" in s:
            segment_times = dict(start_ms=None, end_ms=None, alignment_error=GAP)
        else:
            segment_times = times(s)
        if partial:
            segment_times["chunk"] = s["chunk"]
        start = len(out["words"])
        match = _complete_matches if _legacy_positions else _matches
        locations = match(s["text"], s["words"])
        for j, w in enumerate(s["words"]):
            pair = locations[j] if locations else None
            a, b = (s["char_start"] + x for x in pair) if pair else (None, None)
            out["words"].append(
                dict(text=w["text"], **times(w, s), char_start=a, char_end=b)
            )
        out["segments"].append(
            dict(
                id=i,
                **segment_times,
                char_start=s["char_start"],
                char_end=s["char_end"],
                word_start=start,
                word_end=len(out["words"]),
            )
        )
    out["quality"] = _quality(out["words"])
    if partial:
        out["quality"]["warnings"].append(dict(code=GAP, count=gap_count))
    validate(out)
    if diagnostics is None:
        for note in notes:
            log.warning("Transcript conversion: %s", note)
    return out


def _validate_source(src):
    require(
        isinstance(src, dict)
        and label(src.get("filename"))
        and PureWindowsPath(src["filename"]).name == src["filename"]
        and src["filename"] not in (".", "..")
        and label(src.get("sha256"))
        and re.fullmatch("[a-f0-9]{64}", src["sha256"])
        and index(src.get("duration_ms")),
        "原件信息不完整",
    )
    for key in ("size_bytes", "audio_stream_index"):
        if key in src:
            require(index(src[key]), "无效原件整数")
    if "relative_path" in src:
        r = src["relative_path"]
        require(
            label(r)
            and "\\" not in r
            and not PureWindowsPath(r).anchor
            and ".." not in r.split("/")
            and r.split("/")[-1] == src["filename"],
            "相对路径无效",
        )


def _validate_recognition(info):
    require(
        isinstance(info, dict)
        and label(info.get("model"))
        and label(info.get("language"))
        and re.fullmatch(r"[a-zA-Z]{2,3}(?:-[a-zA-Z0-9]{1,8})*", info["language"]),
        "无效识别信息",
    )
    date = info.get("created_at")
    require(
        label(date)
        and re.fullmatch(r"\d{4}-\d{2}-\d{2}T\d\d:\d\d:\d\d(?:\.\d+)?Z", date),
        "无效 UTC 时间",
    )
    datetime.fromisoformat(date)
    for key in ("model_revision", "aligner"):
        require(info.get(key) is None or label(info[key]), "无效识别元数据")
    if "engine_version" in info:
        require(label(info["engine_version"]), "缺少引擎版本")
    if "parameters" in info:
        params = info["parameters"]
        require(
            isinstance(params, dict)
            and params
            and all(
                type(v) in (str, bool, int, float)
                and (k not in PARAMETERS or _parameter(k, v))
                for k, v in params.items()
            ),
            "无效推理参数",
        )


PARAMETERS = {
    "language_mode",
    "sample_rate",
    "dtype",
    "do_sample",
    "max_new_tokens",
    "dual_alignment",
    "alignment_shift_ms",
    "chunk_target_sec",
    "chunk_search_expand_sec",
    "chunk_strategy",
}


def validate(doc):
    """Validate types, references, time order and recomputable diagnostics."""
    partial = isinstance(doc, dict) and doc.get("schema_version") == PARTIAL_VERSION
    require(
        isinstance(doc, dict)
        and label(doc.get("schema_version"))
        and (
            partial
            or re.fullmatch(r"1\.(0|[1-9]\d*)\.(0|[1-9]\d*)", doc["schema_version"])
        ),
        "不支持的转录格式版本",
    )
    require(
        (doc.get("alignment_status") == "partial" and "quality" in doc)
        if partial
        else "alignment_status" not in doc,
        "版本与对齐状态冲突",
    )
    require(label(doc.get("id")), "缺少转录 ID")
    _validate_source(doc.get("source"))
    _validate_recognition(doc.get("recognition"))
    if "extensions" in doc:
        require(isinstance(doc["extensions"], dict), "扩展必须为对象")
    text = doc.get("text")
    segments = doc.get("segments")
    words = doc.get("words")
    require(
        isinstance(text, str)
        and "\r" not in text
        and isinstance(segments, list)
        and isinstance(words, list)
        and bool(text) == bool(segments) == bool(words),
        "无效转录内容",
    )
    for items in (segments, words):
        last = 0
        for item in items:
            require(isinstance(item, dict), "片段或词类型错误")
            if "alignment_error" in item:
                require(
                    partial
                    and items is segments
                    and "start_ms" in item
                    and "end_ms" in item
                    and item["start_ms"] is None
                    and item["end_ms"] is None
                    and item.get("word_start") == item.get("word_end"),
                    "降级时间无效",
                )
                continue
            require(
                index(item.get("start_ms"))
                and index(item.get("end_ms"))
                and last
                <= item["start_ms"]
                <= item["end_ms"]
                <= doc["source"]["duration_ms"],
                "时间范围无效",
            )
            last = item["start_ms"]
    char = word = 0
    for i, s in enumerate(segments):
        require(
            all(
                index(s.get(k))
                for k in ("id", "char_start", "char_end", "word_start", "word_end")
            ),
            "片段索引无效",
        )
        a, b = s["char_start"], s["char_end"]
        require(
            s["id"] == i
            and char <= a < b <= len(text)
            and not text[char:a].strip()
            and text[a:b].strip()
            and word == s["word_start"] <= s["word_end"] <= len(words),
            "片段范围错误",
        )
        char = b
        for w in words[word : s["word_end"]]:
            require(
                label(w.get("text")) and "char_start" in w and "char_end" in w,
                "词信息无效",
            )
            if "confidence" in w:
                require(numeric(w["confidence"]) and w["confidence"] <= 1, "置信度无效")
            require(
                s["start_ms"] <= w["start_ms"] <= w["end_ms"] <= s["end_ms"],
                "词时间与片段归属冲突",
            )
            x, y = w["char_start"], w["char_end"]
            if x is None and y is None:
                continue
            require(
                index(x) and index(y) and a <= x < y <= b and text[x:y] == w["text"],
                "词字符范围无效",
            )
            a = y
        word = s["word_end"]
    require(not text[char:].strip() and word == len(words), "正文或词未完整覆盖")
    gap_count = _check_chunks(segments) if partial else 0
    if "quality" in doc:
        q = doc["quality"]
        expected = _quality(words)
        require(
            isinstance(q, dict) and isinstance(q.get("warnings", []), list),
            "质量信息无效",
        )
        counts = {
            "UNMAPPED_WORDS": "unmapped_word_count",
            "ZERO_DURATION_WORDS": "zero_duration_word_count",
        }
        for key in counts.values():
            require(
                key not in q or (index(q[key]) and q[key] == expected[key]),
                "质量计数不符",
            )
        seen = set()
        for warning in q.get("warnings", []):
            require(
                isinstance(warning, dict)
                and label(warning.get("code"))
                and index(warning.get("count")),
                "警告项无效",
            )
            code = warning["code"]
            require(
                code not in seen
                and (code not in counts or expected[counts[code]] == warning["count"]),
                "警告计数不符",
            )
            if code == GAP:
                require(partial and warning["count"] == gap_count, "降级警告计数不符")
            seen.add(code)
        require(not partial or GAP in seen, "缺少降级警告")
    json.dumps(doc, allow_nan=False, ensure_ascii=False).encode("utf-8")


def _time(ms):
    seconds, millis = divmod(ms, 1000)
    minutes, seconds = divmod(seconds, 60)
    hours, minutes = divmod(minutes, 60)
    return f"{hours:02}:{minutes:02}:{seconds:02},{millis:03}"


def render(doc):
    """Derive exactly two UTF-8 byte strings from a validated document."""
    validate(doc)
    text = doc["text"]
    txt = text + "\n" if text and not text.endswith("\n") else text
    cues = [
        f"{i}\n{_time(s['start_ms'])} --> {_time(s['end_ms'])}\n"
        f"{text[s['char_start'] : s['char_end']]}\n"
        for i, s in enumerate(
            (s for s in doc["segments"] if s["start_ms"] is not None), 1
        )
    ]
    return txt.encode("utf-8"), "\n".join(cues).encode("utf-8")
