from __future__ import annotations

import contextlib
import io
import json
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

import asr_pipeline as p


class PipelineTests(unittest.TestCase):
    def setUp(self) -> None:
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.db_path = self.root / "pipeline.db"
        self.audio = self.root / "clip.part1.mp3"
        self.audio.write_bytes(b"audio")
        db = p.StateDB(self.db_path)
        try:
            db.upsert_videos(
                "group",
                [("clip.part1", "clip.part1", str(self.root / "clip.part1.mp4"), "clip.part1.mp4", 5, 1)],
            )
            self.item_id = int(db.get_all_group_items("group")[0]["id"])
            db.mark_audio_done(
                self.item_id,
                preset="asr-mp3",
                audio_path=self.audio,
                audio_format="mp3",
                audio_size_bytes=5,
                duration_sec=200,
            )
        finally:
            db.close()

    def test_contract_cases_and_output_paths(self) -> None:
        cases = json.loads((Path(__file__).parent / "fixtures" / "asr_cases.json").read_text(encoding="utf-8"))
        for case in cases:
            with self.subTest(case=case["name"]):
                if case.get("error"):
                    with self.assertRaises(p.AsrProtocolError):
                        p._extract_segments_and_text(case["payload"])
                else:
                    text, segs = p._extract_segments_and_text(case["payload"])
                    self.assertEqual(text, case["text"])
                    self.assertEqual(segs, case["segments"])

        paths = p.build_output_paths(self.root / "out", "group", "nested/clip.part1.mp4", save_json=True)
        self.assertEqual(paths["txt"].name, "clip.part1.txt")
        self.assertEqual(paths["srt"].name, "clip.part1.srt")
        self.assertEqual(paths["json"].name, "clip.part1.json")
        self.assertNotIn("marker", paths)

    def test_dotted_titles_preserve_video_id_and_multi_part_uniqueness(self) -> None:
        p1 = "2021-05-24 - 【主义主义】致分哲小将2.0——为什么分析哲学 [BV19h411Y7bv_p1].mp4"
        p2 = "2021-05-24 - 【主义主义】致分哲小将2.0——为什么分析哲学 [BV19h411Y7bv_p2].mp4"
        out1 = p.build_output_paths(self.root / "out", "bili_23191782", p1, save_json=True, video_id="BV19h411Y7bv_p1")
        out2 = p.build_output_paths(self.root / "out", "bili_23191782", p2, save_json=True, video_id="BV19h411Y7bv_p2")
        self.assertEqual(
            out1["txt"].name,
            "2021-05-24 - 【主义主义】致分哲小将2.0——为什么分析哲学 [BV19h411Y7bv_p1].txt",
        )
        self.assertEqual(
            out2["txt"].name,
            "2021-05-24 - 【主义主义】致分哲小将2.0——为什么分析哲学 [BV19h411Y7bv_p2].txt",
        )
        self.assertNotEqual(out1["txt"], out2["txt"])

        # Already-stripped dotted stem must NOT be truncated at the dot either.
        no_ext = "2024-09-30 - 【实事求是】植青俱乐部账目公示（23.7-24.8） [BV19NxhecEFZ]"
        out_no_ext = p.build_output_paths(self.root / "out", "bili_23191782", no_ext, save_json=True)
        self.assertEqual(out_no_ext["txt"].name, f"{no_ext}.txt")
        self.assertEqual(out_no_ext["srt"].name, f"{no_ext}.srt")
        self.assertEqual(out_no_ext["json"].name, f"{no_ext}.json")

        # Audio output path also strips only known media extensions.
        audio_out = p.build_audio_output_path(self.root / "audio", no_ext, ".mp3", video_id="BV19NxhecEFZ")
        self.assertEqual(audio_out.name, f"{no_ext}.mp3")

        # Shared recorded transcript paths trigger conflict detection and block overwrite.
        db = p.StateDB(self.root / "collision.db")
        try:
            db.upsert_videos(
                "bili_23191782",
                [
                    ("BV19h411Y7bv_p1", "p1", str(self.root / p1), p1, 5, 1),
                    ("BV19h411Y7bv_p2", "p2", str(self.root / p2), p2, 5, 1),
                ],
            )
            rows = db.get_all_group_items("bili_23191782")
            self.assertEqual(p.transcript_output_conflicts(rows, self.root / "out", save_json=True), set())
            shared = self.root / "out" / "bili_23191782" / "2021-05-24 - 【主义主义】致分哲小将2.txt"
            for row in rows:
                db.mark_asr_done(int(row["id"]), txt_path=shared, srt_path=shared.with_suffix(".srt"))
            conflicts = p.transcript_output_conflicts(db.get_all_group_items("bili_23191782"), self.root / "out")
            self.assertEqual(conflicts, {int(r["id"]) for r in rows})
        finally:
            db.close()

    def _run_cli(self, http_fn, *extra: str) -> int:
        args = p.build_parser().parse_args(
            [
                "--db",
                str(self.db_path),
                "transcribe",
                "--group",
                "group",
                "--prefetch",
                "0",
                "--concurrency",
                "1",
                "--poll-retries",
                "0",
                "--output-dir",
                str(self.root / "out"),
                *extra,
            ]
        )
        with (
            patch.object(p, "_http_request", side_effect=http_fn),
            contextlib.redirect_stdout(io.StringIO()),
            contextlib.redirect_stderr(io.StringIO()),
        ):
            return p.cmd_transcribe(args)

    def test_modal_routes_long_audio_to_sync_and_skips_when_already_written(self) -> None:
        calls: list[tuple[str, str]] = []

        def http(method: str, url: str, **kwargs):
            calls.append((method, url))
            payload = {"text": "hello", "segments": [{"start": 0, "end": 1, "text": "hello"}]}
            return 200, json.dumps(payload).encode("utf-8"), "application/json"

        rc = self._run_cli(
            http,
            "--url",
            "https://demo--qwen3-asr-server-serve.modal.run",
            "--api-key",
            "k",
            "--modal-key",
            "mk",
            "--modal-secret",
            "ms",
        )
        self.assertEqual(rc, 0)
        self.assertEqual(len(calls), 1)
        self.assertTrue(calls[0][1].endswith("/v1/asr/transcribe"))
        self.assertEqual((self.root / "out" / "group" / "clip.part1.txt").read_text(encoding="utf-8"), "hello\n")
        self.assertIn("00:00:00,000 --> 00:00:01,000", (self.root / "out" / "group" / "clip.part1.srt").read_text(encoding="utf-8"))

        # Re-run resumes cleanly with zero extra HTTP requests
        calls.clear()
        self.assertEqual(
            self._run_cli(http, "--url", "https://demo--qwen3-asr-server-serve.modal.run", "--api-key", "k", "--modal-key", "mk", "--modal-secret", "ms"),
            0,
        )
        self.assertEqual(calls, [])

    def test_async_poll_generates_local_srt_deletes_remote_and_falls_back_on_503(self) -> None:
        calls: list[tuple[str, str]] = []

        def http(method: str, url: str, **kwargs):
            calls.append((method, url))
            if method == "POST" and url.endswith("/v1/asr/tasks"):
                return 202, json.dumps({"task_id": "t-1"}).encode("utf-8"), "application/json"
            if method == "GET":
                return 200, json.dumps({"status": "completed", "result": {"text": "hi", "segments": [{"start": 0, "end": 1.2, "text": "hi"}]}}).encode("utf-8"), "application/json"
            if method == "DELETE":
                return 200, b"{}", "application/json"
            raise AssertionError(f"unexpected call: {method} {url}")

        self.assertEqual(self._run_cli(http, "--url", "http://fixture.local", "--mode", "async"), 0)
        # Never calls redundant /subtitle endpoint
        self.assertFalse(any("/subtitle" in u for _, u in calls))
        self.assertEqual([m for m, _ in calls], ["POST", "GET", "DELETE"])

        # Now simulate 503 ASYNC_TASKS_DISABLED fallback -> retries transparently on sync endpoint
        calls2: list[tuple[str, str]] = []

        def http_fallback(method: str, url: str, **kwargs):
            calls2.append((method, url))
            if url.endswith("/v1/asr/tasks"):
                raise p.AsrHttpError(503, '{"detail":{"code":"ASYNC_TASKS_DISABLED"}}')
            return 200, json.dumps({"text": "sync-ok", "segments": [{"start": 0, "end": 1, "text": "sync-ok"}]}).encode("utf-8"), "application/json"

        self.assertEqual(self._run_cli(http_fallback, "--url", "http://fixture.local", "--overwrite"), 0)
        self.assertTrue(calls2[-1][1].endswith("/v1/asr/transcribe"))


if __name__ == "__main__":
    unittest.main()
