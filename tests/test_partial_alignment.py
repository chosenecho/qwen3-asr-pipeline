"""P6 conversion, submission binding, recovery and warnings."""

import copy
import json
import unittest
from unittest.mock import patch

from test_asr_cli import CommandFixture
from test_transcript import task, unit

import asr_cli as cli
import asr_m5 as m5
import asr_transcript as t


def sample():
    x = task()
    x.update(
        task_id="saved",
        allow_partial_alignment=True,
        progress=1,
        total_chunks=4,
        completed_chunks=4,
        return_timestamps=True,
    )
    w = unit("好", 0, 0.1)
    v = unit("好", 0.95, 0.95)
    segs = [
        dict(w, id=0, chunk=0, words=[w]),
        {
            "id": 1,
            "chunk": 1,
            "text": "无😀",
            "start": None,
            "end": None,
            "alignment_error": t.GAP,
            "words": [],
        },
        {
            "id": 2,
            "chunk": 2,
            "text": "乙",
            "start": None,
            "end": None,
            "alignment_error": t.GAP,
            "words": [],
        },
        dict(v, id=3, chunk=3, words=[v]),
    ]
    x["result"].update(
        text="好\r\n无😀\n乙\n好",
        api_version="5.2",
        capabilities={"partial_alignment": True},
        alignment_status="partial",
        audio_clock={
            "sample_rate": 16000,
            "frames": 16000,
            "chunk_ends": [4000, 8000, 12000, 16000],
            "end_adjustments": [],
        },
        segments=segs,
        words=[w, v],
    )
    return x


class Conversion(unittest.TestCase):
    def convert(self, x, **kw):
        row = {
            "asr_task_id": "saved",
            "allow_partial_alignment": 1,
            "video_path": "test.wav",
            "source_duration_ms": 1000,
            "audio_stream_index": 0,
            "source_sha256": "a" * 64,
            "time_mapping": {
                "container": {"format_name": "wav", "duration": "1"},
                "tracks": [{"index": 0}],
                "method": "audio",
                "mode": "original",
                "offset_sec": "0",
            },
        }
        return t.convert(json.dumps(x).encode(), {**row, **kw}, transcript_id="local")

    def test_conservation(self):
        d = self.convert(sample())
        self.assertEqual(d["schema_version"], "2.0.0")
        self.assertEqual(d["quality"]["warnings"][-1], {"code": t.GAP, "count": 2})
        self.assertEqual(d["segments"][1]["char_end"], 4)
        self.assertEqual(d["segments"][2]["word_start"], 1)
        self.assertEqual(d["segments"][2]["word_end"], 1)
        self.assertEqual(d["words"][1]["char_start"], 7)
        txt, srt = t.render(d)
        self.assertEqual(txt.decode(), "好\n无😀\n乙\n好\n")
        self.assertEqual(
            srt.decode(),
            "1\n00:00:00,000 --> 00:00:00,100\n好\n\n2\n00:00:00,950 --> 00:00:00,950\n好\n",
        )
        self.assertIn(
            "alignment_status",
            json.loads(t.schema_path(d["schema_version"]).read_bytes())["required"],
        )
        for change in [
            {"quality": {}},
            {"schema_version": "1.0.0"},
            {"alignment_status": "full"},
        ]:
            with self.assertRaises(ValueError):
                t.validate(dict(d, **change))
        for key, val in (
            ("word_end", 2),
            ("start_ms", 0),
            ("chunk", 0),
            ("alignment_error", "bad"),
        ):
            changed = copy.deepcopy(d)
            changed["segments"][1][key] = val
            with self.assertRaises(ValueError):
                t.render(changed)
        d["quality"]["warnings"][-1]["count"] = 1
        with self.assertRaises(ValueError):
            t.validate(d)

    def test_wire_conflicts(self):
        with self.assertRaises(ValueError):
            self.convert(sample(), allow_partial_alignment=0)
        for changes in [
            {"alignment_status": "full"},
            {"api_version": "5.1"},
            {
                "inference_stats": {
                    "accepted": {"unaligned_clips": 1, "speech_clips": 4}
                }
            },
            {"capabilities": {"partial_alignment": 1}},
            {"audio_clock": None},
            {"words": []},
            {"text": "好"},
            {"alignment_status": None},
        ]:
            x = sample()
            x["result"].update(changes)
            with self.assertRaises(ValueError):
                self.convert(x)
        for k in (
            "completed_chunks",
            "allow_partial_alignment",
            "progress",
            "return_timestamps",
            "include_words",
        ):
            x = sample()
            del x[k]
            with self.assertRaises(ValueError):
                self.convert(x)
        for n, changes in [
            (1, {"start": 0}),
            (1, {"chunk": 4}),
            (1, {"chunk": 0}),
            (1, {"words": None}),
            (3, {"chunk": 2}),
            (0, {"words": []}),
            (0, {"end": 0.5}),
            (2, {"alignment_error": "unknown"}),
        ]:
            x = sample()
            x["result"]["segments"][n].update(changes)
            with self.assertRaises(ValueError):
                self.convert(x)
        x = sample()
        x["result"]["audio_clock"]["end_adjustments"] = [
            {"chunk": 1, "word": 0, "local_end_sec": 0.27}
        ]
        with self.assertRaises(ValueError):
            self.convert(x)

    def test_negotiation(self):
        health = {"api_version": "5.2", "capabilities": {"partial_alignment": True}}
        self.assertTrue(m5.negotiated(health))
        for value in (1, "true", False, None):
            self.assertFalse(
                m5.negotiated(dict(health, capabilities={"partial_alignment": value}))
            )
        for version in ("5.1", "5.3", None):
            self.assertFalse(m5.negotiated(dict(health, api_version=version)))
        for capabilities in ({}, None, "partial_alignment"):
            self.assertFalse(m5.negotiated(dict(health, capabilities=capabilities)))
        with patch.object(m5, "ACCEPT_PARTIAL", False):
            self.assertFalse(m5.negotiated(health))


class PartialCLI(CommandFixture):
    def setUp(self):
        super().setUp()
        self.response = sample()
        self.post = {"task_id": "saved", "allow_partial_alignment": True}
        self.db = self.out / ".asr/state.db"

    def http(self, method, url, **kwargs):
        if url == "/health":
            return (
                200,
                json.dumps(
                    {
                        "status": "ok",
                        "readiness": True,
                        "api_version": "5.2",
                        "capabilities": {"partial_alignment": True},
                    }
                ).encode(),
                "",
            )
        self.calls.append(method)
        if method == "POST":
            self.assertEqual(kwargs["data"]["allow_partial_alignment"], "true")
            return 202, json.dumps(self.post).encode(), ""
        if method == "GET":
            return 200, json.dumps(self.response).encode(), ""
        return 200, b"{}", ""

    def test_publish_skip_repair(self):
        del self.post["allow_partial_alignment"]
        self.assertIn("SRT 跳过 2 条", self.call())
        self.assertEqual(self.calls, ["POST", "GET", "DELETE"])
        row = dict(cli.read_rows(self.db)[0])
        self.assertEqual(row["transcript_version"], "2.0.0")
        self.assertEqual(json.loads(row["receipt"])["summary"]["gaps"], 2)
        self.calls.clear()
        with patch.object(m5, "ACCEPT_PARTIAL", False):
            self.assertIn("部分时间戳不可用", self.call())
            for path in ("srt_path", "json_path"):
                from pathlib import Path

                p = Path(row[path])
                contents = p.read_bytes()
                p.unlink()
                self.assertIn("降级 2 片", self.call("--offline"))
                self.assertEqual(contents, p.read_bytes())
            self.assertEqual(
                cli.read_rows(self.db)[0]["transcript_id"], row["transcript_id"]
            )
        self.assertFalse(self.calls)

    def test_conflicting_ack_preserves_original(self):
        self.post["allow_partial_alignment"] = False
        self.call(code=2)
        row = cli.read_rows(self.db)[0]
        self.assertTrue(row["receipt"])
        self.assertEqual(row["asr_task_id"], "saved")
        self.assertEqual(self.calls, ["POST", "GET"])
        self.calls.clear()
        self.call("--offline", code=2)
        self.assertFalse(self.calls)

    def test_malformed_response_keeps_previous_generation(self):
        self.call()
        files = {p: p.read_bytes() for p in self.out.glob("第一*")}
        self.response["result"]["segments"][1]["end"] = 0
        self.call("--overwrite", code=2)
        self.assertEqual(self.calls.count("DELETE"), 1)
        for path, data in files.items():
            self.assertEqual(path.read_bytes(), data)
