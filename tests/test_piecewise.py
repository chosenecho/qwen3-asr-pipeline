"""A repeatable AAC remux fixture with the pilot edit, jumps and final padding."""

import contextlib
import copy
import io
import json
import shutil
import subprocess
import tempfile
import unittest
from fractions import Fraction
from pathlib import Path
from unittest.mock import patch

import asr_cli as cli
import asr_delivery as delivery
import asr_media as media
import asr_piecewise as pw
import asr_pipeline as core
import asr_transcript as transcript


def span(start, end):
    return {"start": Fraction(start, 48000), "end": Fraction(end, 48000)}


class Edges(unittest.TestCase):
    def setUp(self):
        self.clock = pw.Projection(
            {
                "frames": {
                    "samples": 10240,
                    "last_duration": 1008,
                    "anchors": [
                        [0, 0, 0],
                        [2, 2048, 2040],
                        [3, 3072, 4656],
                        [6, 6144, 8752],
                    ],
                    "end_pts": 12832,
                }
            }
        )

    def test_adjacent_samples_and_multi_jump(self):
        project = self.clock.span
        self.assertEqual(project(span(3071, 3072)), (3063, 3064))
        self.assertEqual(project(span(3072, 3072)), (4656, 4656))
        self.assertEqual(project(span(3072, 3073)), (4656, 4657))
        self.assertEqual(project(span(2048, 6145)), (2040, 8753))
        self.assertEqual(project(span(10224, 10224)), (12832, 12832))
        for a, b in ((2047, 2049), (10224, 10225), (10240, 10240)):
            with self.assertRaises(ValueError):
                project(span(a, b))

    def test_malformed_stream(self):
        lines = [b"packet,0,1024,SHA256:" + b"a" * 64, b"frame,0,1024,1024"]
        for data in (lines[:1], lines + [lines[0]], lines + [lines[0], lines[1]]):
            with self.assertRaises(ValueError):
                pw.scan(iter(data), (0, [(2, 1024)]), {})

    def test_unknown_adjustments_and_drift(self):
        first = [[0, 0, 0], [2, 2048, 2040], [3, 3072, 4656]]
        for suffix in (
            [[6, 6144, 8740]],
            [[6, 6144, 8736]],
            [[6, 6144, 7640]],
            [[6, 6144, 8752], [9, 9216, 12848], [12, 12288, 16944]],
        ):
            with self.assertRaises(ValueError):
                pw._jumps(first + suffix, 20)


@unittest.skipUnless(
    shutil.which("ffmpeg") and shutil.which("ffprobe"), "FFmpeg required"
)
class Pilot(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        folder = tempfile.TemporaryDirectory()
        cls.addClassCleanup(folder.cleanup)
        root = Path(folder.name).resolve()

        def ff(*args):
            subprocess.run(
                ["ffmpeg", "-nostdin", "-v", "error", *args], cwd=root, check=True
            )

        ff(
            "-f",
            "lavfi",
            "-i",
            "sine=sample_rate=48000:duration=2",
            "-ac",
            "2",
            "-c:a",
            "aac",
            "-f",
            "adts",
            "a.aac",
        )
        ff("-i", "a.aac", "-c:a", "copy", "a.m4a")
        pts = r"1024*N-8*gte(N\,2)+1592*gte(N\,3)+1024*gte(N\,60)"
        ff(
            "-i",
            "a.m4a",
            "-c:a",
            "copy",
            "-bsf:a",
            f"setts=pts={pts}:dts={pts}:duration=1008",
            "source.mp4",
        )
        src = root / "source.mp4"
        cls.cache = root / "cache"
        row = {
            "id": 1,
            "video_path": str(src),
            "source_fingerprint": core.stamp(src),
            "asr_task_id": None,
            "audio_path": None,
        }
        prepared = media.prepare(row, cls.cache)
        cls.saved = dict(
            row,
            **prepared.evidence,
            audio_path=str(prepared.path),
            audio_preset=prepared.preset,
            audio_status="done",
            audio_fingerprint=core.stamp(prepared.path),
        )
        cls.mapping = json.loads(cls.saved["time_mapping"])
        cls.frames = cls.mapping["pcm"]["frames"]

    def setUp(self):
        self.row = dict(
            self.saved, asr_task_id="id", time_mapping=copy.deepcopy(self.mapping)
        )
        self.words = [
            {"text": "a", "start": a, "end": b}
            for a, b in [(0.0005, 0.0015), (0.01, 0.064), (0.064, 0.064), (0.064, 1.5)]
        ]
        self.clock = {
            "sample_rate": 16000,
            "frames": self.frames,
            "chunk_ends": [self.frames],
            "end_adjustments": [],
        }
        self.result = {
            "model": "m",
            "text": "aaaa",
            "duration_sec": round(self.frames / 16000, 3),
            "words": self.words,
            "segments": [
                {"id": 0, "start": 0, "end": 1.5, "text": "aaaa", "words": self.words}
            ],
            "audio_clock": self.clock,
        }

    def convert(self):
        raw = json.dumps(
            {
                "task_id": "id",
                "completed_at": 10000,
                "status": "completed",
                "result": self.result,
            }
        ).encode()
        return transcript.convert(raw, self.row, transcript_id="doc")

    def test_remux_ownership_and_rounding(self):
        self.assertEqual(self.mapping["frames"]["changes"], [0, -8, 1592, 1024])
        self.assertEqual(self.mapping["frames"], self.mapping["upload"]["frames"])
        doc = self.convert()
        self.assertEqual(
            [(w["start_ms"], w["end_ms"]) for w in doc["words"]],
            [(0, 2), (10, 64), (97, 97), (97, 1554)],
        )
        self.assertEqual(doc["segments"][0]["word_end"], 4)
        txt, srt = transcript.render(doc)
        self.assertEqual(txt, b"aaaa\n")
        self.assertIn(b"00:00:01,554", srt)

    def test_text_only_chunk_across_pts_jump(self):
        self.row.update(allow_partial_alignment=1)
        self.clock.update(chunk_ends=[800, 1600, self.frames])
        left = {"text": "a", "start": 0, "end": 0.04}
        right = {"text": "a", "start": 0.1, "end": 1.5}
        self.result.update(
            alignment_status="partial",
            api_version="5.2",
            capabilities={"partial_alignment": True},
            text="a\n缺\na",
            words=[left, right],
            segments=[
                dict(left, id=0, chunk=0, words=[left]),
                {
                    "id": 1,
                    "chunk": 1,
                    "text": "缺",
                    "start": None,
                    "end": None,
                    "words": [],
                    "alignment_error": transcript.GAP,
                },
                dict(right, id=2, chunk=2, words=[right]),
            ],
        )
        wire = {
            "task_id": "id",
            "completed_at": 10000,
            "status": "completed",
            "progress": 1,
            "completed_chunks": 3,
            "total_chunks": 3,
            "allow_partial_alignment": True,
            "return_timestamps": True,
            "include_words": True,
            "result": self.result,
        }
        doc = transcript.convert(wire, self.row, transcript_id="doc")
        self.assertEqual(
            doc,
            transcript.convert(
                json.dumps(wire).encode(), self.row, transcript_id="doc"
            ),
        )
        self.assertEqual(
            [(s["start_ms"], s["end_ms"]) for s in doc["segments"]],
            [(0, 40), (None, None), (133, 1554)],
        )
        txt, srt = transcript.render(doc)
        self.assertEqual(txt, "a\n缺\na\n".encode())
        self.assertIn(b"2\n00:00:00,133 --> 00:00:01,554", srt)
        self.clock.update(chunk_ends=[800, 1600, self.frames - 1])
        with self.assertRaises(ValueError):
            transcript.convert(wire, self.row, transcript_id="doc")

    def test_no_fallback_or_cache_reinterpretation(self):
        with patch.object(media, "probe", side_effect=AssertionError):
            self.assertIsNone(media.prepare(self.saved, self.cache))
            with self.assertRaises(ValueError):
                media.prepare(
                    dict(
                        self.saved,
                        time_mapping=json.dumps(dict(self.mapping, version=2)),
                    ),
                    self.cache,
                )
        src = Path(self.saved["video_path"])
        info = media.probe(src)
        with patch.object(
            subprocess,
            "run",
            return_value=subprocess.CompletedProcess([], 1, stderr=b"failed"),
        ) as run:
            with self.assertRaises(ValueError):
                media.extract(src, self.cache, 2, info, 2, self.mapping["frames"])
            self.assertEqual(run.call_count, 1)

    def test_reject_mapping_conflict(self):
        for key, value in [("version", 2), ("offset_sec", "0"), ("mode", "flac")]:
            self.row["time_mapping"] = dict(self.mapping, **{key: value})
            with self.assertRaises(ValueError):
                self.convert()
        for anchors in (
            self.mapping["frames"]["anchors"][1:],
            list(reversed(self.mapping["frames"]["anchors"])),
        ):
            m = self.row["time_mapping"] = copy.deepcopy(self.mapping)
            m["frames"]["anchors"] = m["upload"]["frames"]["anchors"] = anchors
            m["binding_sha256"] = pw.seal(m, self.row)
            with self.assertRaises(ValueError):
                self.convert()

    def run_cli(self, out, raw, *options):
        events = []

        def request(client, method, url, **kwargs):
            if url == "/health":
                return 200, b'{"status":"ok","readiness":true}', ""
            events.append(method)
            if method == "POST":
                return 202, b'{"task_id":"id"}', ""
            if method == "GET":
                return 200, raw, ""
            return 200, b"{}", ""

        with (
            patch.object(cli.Client, "request", request),
            patch.object(cli, "last_library", return_value=out.parent / "last"),
            contextlib.redirect_stdout(io.StringIO()),
            contextlib.redirect_stderr(io.StringIO()),
        ):
            status = cli.main(
                [
                    self.saved["video_path"],
                    "-o",
                    str(out),
                    "--url",
                    "http://127.0.0.1:19199",
                    *options,
                ]
            )
        return status, events

    def test_hold_new_and_cached_but_replay_bound_mapping(self):
        with patch.object(pw, "ACCEPT_NEW", False):
            with self.assertRaisesRegex(ValueError, "待核"):
                media.prepare(self.saved, self.cache)
            with patch.object(media, "extract", side_effect=AssertionError):
                self.assertEqual(
                    self.run_cli(self.cache.parent / "blocked", b""), (2, [])
                )
            self.assertEqual(len(self.convert()["words"]), 4)

    def test_missing_clock_keeps_receipt_and_never_reposts(self):
        out = self.cache.parent / "legacy"
        self.result.pop("audio_clock")
        raw = json.dumps(
            {
                "task_id": "id",
                "status": "completed",
                "completed_at": 10000,
                "result": self.result,
            }
        ).encode()
        self.assertEqual(self.run_cli(out, raw), (2, ["POST", "GET"]))
        db = out / ".asr/state.db"
        (row,) = cli.read_rows(db)
        self.assertEqual(row["asr_task_id"], "id")
        self.assertTrue(row["transcript_id"])
        key = json.loads(row["receipt"])["key"]
        source = db.parent / "results" / key / "response"
        self.assertEqual(source.read_bytes(), raw)
        with patch.object(media, "prepare", side_effect=AssertionError):
            self.assertEqual(self.run_cli(out, raw), (2, []))
            self.assertEqual(self.run_cli(out, raw, "--offline"), (2, []))
        self.assertFalse(Path(row["json_path"]).exists())
        self.assertEqual(cli.read_rows(db)[0]["transcript_id"], row["transcript_id"])
        self.assertEqual(source.read_bytes(), raw)

    def test_tampered_receipt_cannot_publish_or_clean_up(self):
        out = self.cache.parent / "tampered"
        raw = json.dumps(
            {
                "task_id": "id",
                "status": "completed",
                "completed_at": 10000,
                "result": self.result,
            }
        ).encode()
        with patch.object(delivery, "_convert", side_effect=ValueError("stop")):
            self.assertEqual(self.run_cli(out, raw), (2, ["POST", "GET"]))
        db = out / ".asr/state.db"
        (row,) = cli.read_rows(db)
        altered = json.loads(row["time_mapping"])
        altered["version"] = 2
        with contextlib.closing(core.StateDB(db)) as state:
            state.update(row["id"], time_mapping=json.dumps(altered))
            self.assertEqual(self.run_cli(out, raw, "--offline"), (2, []))
            self.assertFalse(Path(row["json_path"]).exists())
            state.update(row["id"], time_mapping=row["time_mapping"])
            with patch.object(pw, "ACCEPT_NEW", False):
                self.assertEqual(self.run_cli(out, raw, "--offline"), (0, []))
            (published,) = cli.read_rows(db)
            self.assertEqual(published["transcript_id"], row["transcript_id"])
            state.update(row["id"], time_mapping=json.dumps(altered))
            from types import SimpleNamespace

            client = SimpleNamespace(
                ep=SimpleNamespace(base_url="http://127.0.0.1:19199")
            )
            with contextlib.redirect_stderr(io.StringIO()):
                self.assertEqual(delivery.cleanup(state, client), 1)
            self.assertEqual(
                state.conn.execute("SELECT count(*) FROM cleanup").fetchone()[0], 1
            )

    def test_reject_bad_clocks(self):
        for clock in [
            None,
            "bad",
            dict(self.clock, frames=True),
            dict(self.clock, frames=self.frames - 1, chunk_ends=[self.frames - 1]),
            dict(self.clock, chunk_ends=[self.frames, self.frames]),
            dict(self.clock, chunk_ends=[self.frames - 1]),
            dict(
                self.clock,
                end_adjustments=[{"chunk": 0, "word": 0, "local_end_sec": 2.08}],
            ),
        ]:
            self.result["audio_clock"] = clock
            with self.assertRaises(ValueError):
                self.convert()

    def test_conflict_before_rounding(self):
        self.words[0].update(start=0.0426, end=0.0427)
        self.words[1].update(start=0.043)
        with self.assertRaisesRegex(ValueError, "逆序"):
            self.convert()
        self.words[0].update(start=0.0426, end=0.0426)
        self.words[1].update(start=0.0427)
        with self.assertRaisesRegex(ValueError, "逆序"):
            self.convert()
