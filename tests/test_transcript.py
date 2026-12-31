"""Self-contained P2 conversion and recovery cases, without the local archive."""

import copy
import hashlib
import json
import unittest

from asr_transcript import convert, validate, render, parse, schema_path
from asr_m5 import task_envelope, validate_result


def unit(text, a=0, b=0.5):
    return dict(text=text, start=a, end=b)


def task(text="好", words=None):
    if words is None:
        words = [unit(text)]
    return dict(
        task_id="remote",
        status="completed",
        completed_at=2,
        include_words=True,
        result=dict(
            text=text,
            language="unknown",
            model="asr",
            duration_sec=1,
            segments=[dict(unit(text), id=0, words=copy.deepcopy(words))],
            words=words,
        ),
    )


class Conversion(unittest.TestCase):
    def setUp(self):
        self.row = dict(
            asr_task_id="remote",
            video_path="folder/test.wav",
            source_duration_ms=1000,
            audio_stream_index=0,
            source_sha256="a" * 64,
            time_mapping=dict(
                container=dict(format_name="wav", duration="1"),
                tracks=[dict(index=0)],
                method="audio",
                mode="original",
                offset_sec="0",
            ),
        )
        self.events = []

    def convert(self, x):
        return convert(x, self.row, transcript_id="local", diagnostics=self.events)

    def test_schema_and_upgrade(self):
        self.assertIn("recognition", parse(schema_path().read_bytes())["required"])
        d = self.convert(task())
        d.update(schema_version="1.3.5", future=True)
        validate(d)
        for v in ("2.0.0", "1.1", "1.00.1"):
            with self.assertRaises(ValueError):
                validate(dict(d, schema_version=v))

    def test_text_and_unicode(self):
        x = task("Hi 😀中", [unit("Hi"), unit("😀"), unit("中")])
        x["result"].update(text=" \r\nHi 😀中\t\r\n", language="English")
        raw = json.dumps(x).encode()
        transport = task_envelope(raw, "remote")
        self.assertEqual(validate_result(transport)[0], " \nHi 😀中\t\n")
        doc = self.convert(raw)
        self.assertEqual(doc["words"][1]["char_start"], 5)
        self.assertEqual(doc["recognition"]["language"], "en")
        self.assertEqual(
            render(doc),
            (
                " \nHi 😀中\t\n".encode(),
                "1\n00:00:00,000 --> 00:00:00,500\nHi 😀中\n".encode(),
            ),
        )
        self.assertEqual(x["result"]["text"], " \r\nHi 😀中\t\r\n")

    def test_offline_provenance(self):
        x = task()
        x["result"].update(
            parameters=dict(do_sample=False, sample_rate="16000", api_key="secret"),
            language="Chinese",
            aligner="Qwen/FA",
            engine_version=None,
            model_revision=None,
            inference_stats={"execution": {"oom_retries": 1}},
            aligner_revision="abc",
            future="ignored",
        )
        d = self.convert(x)
        self.assertEqual(
            d["recognition"],
            dict(
                model="asr",
                language="zh",
                created_at="1970-01-01T00:00:02Z",
                aligner="Qwen/FA",
                parameters=dict(do_sample=False),
            ),
        )
        self.assertTrue(self.events)
        self.assertNotIn("secret", json.dumps([d, self.events]))

    def test_archive_identity(self):
        raw = json.dumps(task()).encode()
        self.row.update(
            asr_task_id=None,
            digests=json.dumps({"json": hashlib.sha256(raw).hexdigest()}),
        )
        self.assertEqual(self.convert(raw)["id"], "local")
        for invalid in (raw + b" ", task()):
            with self.assertRaises(ValueError):
                self.convert(invalid)

    def test_invalid_evidence(self):
        for change in [
            dict(time_mapping=None),
            dict(source_sha256="ABC"),
            dict(audio_stream_index=True),
            dict(asr_task_id="different"),
            dict(asr_phase="upload_conflict"),
            dict(transcript_id="other"),
        ]:
            with self.subTest(change=change), self.assertRaises(ValueError):
                convert(task(), dict(self.row, **change), transcript_id="local")
        self.row["time_mapping"]["tracks"].append(dict(index=1))
        with self.assertRaises(ValueError):
            self.convert(task())

    def test_silence_needs_success(self):
        x = task("", [])
        x["result"]["segments"] = []
        self.assertEqual(render(self.convert(x)), (b"", b""))
        for change in [
            dict(error="bad"),
            dict(status="failed"),
            dict(include_words=False),
            dict(completed_at=None),
            dict(progress=0.9),
            dict(truncated=True),
            dict(completed_chunks=1, total_chunks=2),
        ]:
            with self.assertRaises(ValueError):
                self.convert(dict(x, **change))

    def test_mixed_positions_preserve_content_and_times(self):
        raw = task("甲，A.B！乙", [unit("甲", 0, 0), unit("AB"), unit("乙")])
        old = convert(raw, self.row, transcript_id="local", _legacy_positions=True)
        current = self.convert(raw)
        self.assertEqual(render(old), render(current))
        self.assertEqual(current["quality"]["unmapped_word_count"], 1)
        self.assertEqual(current["quality"]["zero_duration_word_count"], 1)
        self.assertEqual(
            [(w["char_start"], w["char_end"]) for w in current["words"]],
            [(0, 1), (None, None), (6, 7)],
        )
        for word, prior in zip(current["words"], old["words"], strict=True):
            for key in ("start_ms", "end_ms", "text"):
                self.assertEqual(word[key], prior[key])

    def test_repeated_words(self):
        x = task("好好", [unit("好"), unit("好")])
        d = self.convert(x)
        self.assertEqual([w["char_start"] for w in d["words"]], [0, 1])
        x = task("好好", [unit("好")])
        for nested in (True, False):
            if not nested:
                del x["result"]["segments"][0]["words"]
            d = self.convert(x)
            self.assertEqual(d["quality"]["unmapped_word_count"], 1)
            self.assertIsNone(d["words"][0]["char_end"])
        x["result"]["segments"] = [dict(unit("好"), id=i) for i in (0, 1)]
        with self.assertRaises(ValueError):
            self.convert(x)
        x["result"]["segments"][1].update(start=0.5, end=1)
        self.assertEqual(self.convert(x)["segments"][0]["word_end"], 1)

    def test_abbreviations(self):
        for word in ["F1", "WTO", "USA"]:
            x = task(".".join(word) + ".", [unit(word)])
            x["result"]["segments"] = [
                dict(unit(c + "."), id=i, words=[unit(word)])
                for i, c in enumerate(word)
            ]
            orig = copy.deepcopy(x)
            d = self.convert(x)
            self.assertEqual(x, orig)
            self.assertEqual(len(d["segments"]), 1)
            self.assertEqual(len(d["words"]), 1)
            self.assertEqual(self.events[-1]["repair"], "punctuation_split")
            x["result"]["segments"][0]["text"] = "Z."
            x["result"]["text"] = "Z" + x["result"]["text"][1:]
            with self.assertRaises(ValueError):
                self.convert(x)

    def test_offset_and_ties(self):
        self.row.update(
            source_duration_ms=6000,
            time_mapping=dict(
                method="pts",
                mode="copy",
                offset_sec="5",
                tracks=[dict(index=0, time_base="1/1000")],
                container=dict(start_time="0", duration="6"),
                frames=dict(
                    first=5,
                    frames=10,
                    samples=16000,
                    sample_rate=16000,
                    max_error_sec=0,
                ),
            ),
        )
        x = task("好", [unit("好", 0.0005, 0.0015)])
        x["result"]["segments"][0].update(start=0.0005, end=0.0015)
        d = self.convert(json.dumps(x))
        for item in (d["words"][0], d["segments"][0]):
            self.assertEqual((item["start_ms"], item["end_ms"]), (5000, 5002))
        self.assertIn(b"00:00:05,000 --> 00:00:05,002", render(d)[1])
        self.row["time_mapping"]["frames"]["max_error_sec"] = 0.01
        with self.assertRaises(ValueError):
            self.convert(x)

    def test_zero_and_normalization(self):
        d = self.convert(task("三", [unit("3", 0.1, 0.1)]))
        self.assertEqual([w["count"] for w in d["quality"]["warnings"]], [1, 1])
        self.assertIsNone(d["words"][0]["char_start"])

    def test_refuse_conflicts(self):
        for field, value in [
            ("id", True),
            ("id", 1),
            ("text", "坏"),
            ("start", float("nan")),
            ("start", -0.1),
            ("end", 2),
            ("end", "1"),
            ("words", [unit("坏")]),
        ]:
            x = task()
            x["result"]["segments"][0][field] = value
            with self.subTest(field=field), self.assertRaises(ValueError):
                self.convert(x)
        for raw in ['{"a":1,"a":1}', '{"n":NaN}', '{"n":Infinity}']:
            with self.assertRaises(ValueError):
                parse(raw)

    def test_invalid_references(self):
        for key, field, value in [
            ("segments", "word_end", 0),
            ("segments", "char_start", 1),
            ("words", "char_end", None),
            ("words", "char_end", 2),
            ("words", "end_ms", 1001),
            ("words", "start_ms", False),
            ("words", "confidence", float("nan")),
        ]:
            d = self.convert(task())
            d[key][0][field] = value
            with self.assertRaises(ValueError):
                render(d)
        d = self.convert(task())
        d["quality"]["zero_duration_word_count"] = 2
        with self.assertRaises(ValueError):
            validate(d)
