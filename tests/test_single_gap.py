import io
import tempfile
import unittest
from fractions import Fraction
from pathlib import Path
from unittest.mock import patch

import asr_media as media
import asr_piecewise as pw
import asr_transcript as tr
from asr_m5 import Client


class SingleGap(unittest.TestCase):
    def scan(self, rate, shifts):
        stream = b"".join(
            f"{i * 1024 + d},0,1024\n".encode() for i, d in enumerate(shifts)
        )
        with patch.object(media.subprocess, "Popen") as run:
            proc = run.return_value.__enter__.return_value
            proc.stdout = io.BytesIO(stream)
            proc.wait.return_value = 0
            return media.frame_clock(
                Path("example.m4a"),
                dict(sample_rate=rate, time_base=f"1/{rate}"),
                single_gap=True,
            )

    def test_projection_and_identity(self):
        for rate, cut, gap in [(32000, 3, 160), (44100, 8, 441), (48000, 5, 960)]:
            f = self.scan(rate, [0] * cut + [gap] * (20 - cut))
            duration = f["end_pts"] / rate
            track = dict(
                codec_name="aac",
                profile="LC",
                index=0,
                sample_rate=str(rate),
                time_base=f"1/{rate}",
                start_pts=0,
                start_time="0",
                duration_ts=f["end_pts"],
            )
            pcm = round(f["samples"] * 16000 / rate)
            mapping = dict(
                method=pw.SINGLE,
                version=1,
                mode="original",
                tracks=[track],
                frames=f,
                pcm=dict(rate=16000, channels=1, frames=pcm, mode="continuous_s16le"),
                container=dict(
                    format_name="mov,mp4", start_time="0", duration=str(duration)
                ),
            )
            row = dict(
                video_path="different.m4a",
                audio_stream_index=0,
                audio_preset="original",
                audio_version="s",
                source_version="s",
                audio_sha256="a" * 64,
                source_sha256="a" * 64,
                source_duration_ms=round(duration * 1000),
            )
            mapping["binding_sha256"] = pw.seal(mapping, row)
            pw.validate(mapping, row)
            proj = pw.Projection(mapping)

            def span(a, b):
                return proj.span(dict(start=Fraction(a, rate), end=Fraction(b, rate)))

            n = cut * 1024
            self.assertEqual(span(n - 1, n), (n - 1, n))
            self.assertEqual(span(n, n), (n + gap, n + gap))
            self.assertEqual(span(n - 1, n + 2), (n - 1, n + 2 + gap))
            self.assertEqual(span(n, 20 * 1024), (n + gap, 20 * 1024 + gap))
            clock = dict(
                sample_rate=16000,
                frames=pcm + 10,
                chunk_ends=[pcm + 10],
                end_adjustments=[],
            )
            with self.assertRaises(ValueError):
                tr._check_clock(clock, round((pcm + 10) / 16000, 3), [], mapping, 1)
            f["anchors"][1][2] += 100
            with self.assertRaises(ValueError):
                pw.validate(mapping, row)
            mapping["binding_sha256"] = pw.seal(mapping, row)
            with self.assertRaises(ValueError):
                pw.validate(mapping, row)

    def test_reject_unsupported(self):
        for shifts in (
            [0, -30, -30],
            [0, 100, 200, 200],
            [0, 40, 41, 42],
            [0, 128, 0],
            [0, 0, 32],
        ):
            with self.assertRaises(ValueError):
                self.scan(48000, shifts)

    def test_modal_requests_negotiated_mode(self):
        client = Client.__new__(Client)
        client.chunk_upload = True
        client.allow_partial_alignment = True

        def request(method, route, **kw):
            if method == "POST":
                self.assertEqual(kw["params"]["allow_partial_alignment"], "true")
                return (
                    200,
                    '{"task_id":"'
                    + route.split("/")[-1]
                    + '","allow_partial_alignment":true}',
                    "application/json",
                )

        client.request = request
        client.retry = lambda op, **kw: op()
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "audio.m4a"
            path.write_bytes(b"abc")
            self.assertTrue(client.submit(path))
            self.assertFalse(client.alignment_conflict)
