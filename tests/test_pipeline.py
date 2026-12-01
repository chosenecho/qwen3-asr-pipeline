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
