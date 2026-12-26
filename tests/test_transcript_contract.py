"""Upgrade boundaries shared by M5 (including pre-5.1) and the v1 CLI."""

import hashlib
import io
import json
import unittest
from unittest.mock import patch

import asr_media
from asr_transcript import convert, render
from test_transcript import task


class Contract(unittest.TestCase):
    def setUp(self):
        self.row = dict(
            asr_task_id="remote",
            video_path="folder/example.wav",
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

    def convert(self, raw):
        self.notes = []
        return convert(raw, self.row, transcript_id="doc", diagnostics=self.notes)

    def test_unknown_optional_fields_do_not_change_delivery(self):
        original = task()
        baseline = self.convert(json.dumps(original).encode())
        for extras in [
            dict(
                future_field={"token": "not for delivery"},
                capabilities={"future": True},
            ),
            dict(
                api_version=None, capabilities=None, parameters=None, audio_clock=None
            ),
            dict(
                api_version=5.1,
                engine_version=[],
                capabilities="true",
                aligner_revision=9,
                inference_stats="invalid",
                parameters={"sample_rate": "16000"},
                audio_clock={"frames": "16000"},
            ),
        ]:
            original["result"].update(extras)
            raw = json.dumps(original).encode()
            self.assertEqual(self.convert(raw), baseline)
        self.assertEqual(
            {x["ignored"] for x in self.notes},
            {
                "api_version",
                "engine_version",
                "capabilities",
                "aligner_revision",
                "inference_stats",
                "parameters",
                "audio_clock",
            },
        )

    def test_declared_missing_metadata_never_filled_from_health(self):
        original = task()
        original["result"]["capabilities"] = {
            "detected_language": True,
            "model_provenance": True,
            "inference_stats": True,
        }
        original["result"].pop("language")
        doc = self.convert(original)
        self.assertEqual(doc["recognition"]["language"], "und")
        self.assertNotIn("model_revision", doc["recognition"])
        self.assertEqual(
            {x["missing"] for x in self.notes},
            {"language", "model_revision", "aligner_revision", "inference_stats"},
        )

    def test_clock_consistency_including_half_tick(self):
        original = task()
        base = render(self.convert(original))
        clock = dict(
            sample_rate=16000,
            frames=16008,
            chunk_ends=[8000, 16008],
            end_adjustments=[],
        )
        original["result"]["audio_clock"] = clock
        self.assertEqual(render(self.convert(json.dumps(original).encode())), base)
        for changes in [
            dict(frames=16009, chunk_ends=[16009]),
            dict(chunk_ends=[0, 16008]),
            dict(chunk_ends=[8000, 8000, 16008]),
            dict(chunk_ends=[16000]),
            dict(sample_rate=8000),
        ]:
            original["result"]["audio_clock"] = {**clock, **changes}
            with self.assertRaisesRegex(ValueError, "时钟"):
                self.convert(original)

    def test_hash_progress_uses_one_stream_and_validates_length(self):
        data = b"x" * (1024**2 + 11)
        stream = io.BytesIO(data)
        with (
            patch("asr_media.time.monotonic", side_effect=[0, 1, 3]),
            patch("sys.stderr", new_callable=io.StringIO) as err,
        ):
            value = asr_media._large_digest(stream, len(data), "movie.mp4")
        self.assertIn("SHA-256", err.getvalue())
        self.assertEqual(value, hashlib.sha256(data).hexdigest())
        self.assertEqual(stream.tell(), len(data))
        with self.assertRaisesRegex(ValueError, "长度"):
            asr_media._large_digest(io.BytesIO(data), len(data) + 1, "movie.mp4")
