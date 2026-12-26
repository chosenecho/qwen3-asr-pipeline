import contextlib
import io
import json
import os
import tempfile
import threading
import unittest
from pathlib import Path
from unittest.mock import patch

import asr_cli as cli


class CommandFixture(unittest.TestCase):
    def setUp(self):
        stack = contextlib.ExitStack()
        self.addCleanup(stack.close)
        self.root = Path(stack.enter_context(tempfile.TemporaryDirectory())).resolve()
        self.src = self.root / "视频"
        self.src.mkdir()
        self.out = self.root / "视频_transcripts"
        self.audio = self.src / "第一讲.1.wav"
        self.audio.write_bytes(b"original")
        self.calls = []
        self.interrupt = False
        self.encodes = 0
        stack.enter_context(
            patch.object(cli, "last_library", return_value=self.root / "last")
        )
        stack.enter_context(
            patch.dict(os.environ, ASR_ENDPOINT="lab", ASR_LAB_BASE_URL="http://m5")
        )
        stack.enter_context(patch.object(cli.Client, "request", self.http))
        stack.enter_context(patch.object(cli.asr_media, "extract", self.encode))
        stack.enter_context(
            patch.object(
                cli.asr_media,
                "probe",
                return_value=cli.asr_media.Media(
                    {"format_name": "wav", "duration": "1"},
                    [{"codec_name": "aac", "index": 0}],
                    1,
                ),
            )
        )

    def encode(self, source, cache, item, codec, seconds, segmented=None):
        self.assertIsNone(segmented)
        dest = cache / f"{item}.m4a"
        self.encodes += 1
        dest.parent.mkdir(parents=True, exist_ok=True)
        dest.write_bytes(b"encoded")
        return dest, "copy", seconds, {}

    def http(self, method, url, **kwargs):
        if url == "/health":
            return 200, b'{"status":"ok","readiness":true}', ""
        self.calls.append(method)
        if method == "POST":
            self.assertTrue(url.endswith("/v1/asr/tasks"))
            self.assertEqual(kwargs["data"]["include_words"], "true")
            return 202, b'{"task_id":"saved"}', ""
        if method == "GET":
            self.assertTrue(url.endswith("/tasks/saved"))
            if self.interrupt:
                raise KeyboardInterrupt
            return (
                200,
                json.dumps(
                    {
                        "task_id": "saved",
                        "status": "completed",
                        "completed_at": 1700000000,
                        "result": {
                            "model": "Qwen3-ASR",
                            "duration_sec": 1,
                            "text": "你好",
                            "segments": [
                                {
                                    "id": 0,
                                    "start": 0,
                                    "end": 1,
                                    "text": "你好",
                                    "words": [{"text": "你好", "start": 0, "end": 1}],
                                }
                            ],
                            "words": [{"text": "你好", "start": 0, "end": 1}],
                        },
                    }
                ).encode(),
                "",
            )
        return 200, b"{}", ""

    def call(self, *args, source=None, code=0):
        output = io.StringIO()
        with contextlib.redirect_stdout(output), contextlib.redirect_stderr(output):
            actual = cli.main([str(source or self.src), *args])
        self.assertEqual(actual, code, output.getvalue())
        return output.getvalue()


class Command(CommandFixture):
    def test_mixed_incremental_cleanup_and_repair(self):
        sub = self.src / "sub"
        sub.mkdir()
        (sub / "movie.mp4").write_bytes(b"video")
        (sub / "notes.md").write_text("ignore")
        self.call("--dry-run")
        self.assertFalse(self.out.exists())
        self.assertFalse(self.calls)
        self.call()
        self.assertEqual(self.encodes, 1)
        self.assertFalse(list((self.out / ".asr/audio").iterdir()))
        self.assertEqual(self.audio.read_bytes(), b"original")
        self.assertIn("你好", (self.out / "第一讲.1.srt").read_text(encoding="utf8"))
        self.assertTrue(json.loads((self.out / "sub/movie.json").read_bytes())["words"])
        self.assertIn("done", self.call(source="status"))
        self.calls.clear()
        self.call()
        self.assertEqual(self.encodes, 1)
        self.assertEqual(self.calls, [])
        (self.out / "sub/movie.txt").unlink()
        self.call("--keep-audio")
        self.assertEqual(self.calls, [])
        self.assertEqual(self.encodes, 1)
        self.assertFalse(list((self.out / ".asr/audio").iterdir()))
        self.audio.write_bytes(b"changed")
        self.assertIn("变更", self.call("--dry-run"))
        self.call()
        self.assertEqual(self.calls.count("POST"), 1)

    def test_resume_without_cache(self):
        movie = self.src / "a.mp4"
        movie.write_bytes(b"source")
        self.interrupt = True
        self.call(source=movie, code=130)
        out = self.src / "a_transcripts"
        self.assertIn("saved", self.call("-o", str(out), source="status"))
        self.call("--overwrite", source=movie, code=2)
        next((out / ".asr/audio").iterdir()).unlink()
        self.interrupt = False
        self.call(source=movie)
        self.assertEqual(self.calls, ["POST", "GET", "GET", "DELETE"])
        self.assertEqual(self.encodes, 1)

    def test_active_source_change_and_endpoint_change(self):
        self.interrupt = True
        self.call(code=130)
        self.interrupt = False
        self.call("--url", "http://another", code=2)
        self.audio.write_bytes(b"replacement")
        self.call(code=2)
        self.assertEqual(self.calls, ["POST", "GET"])
        self.assertIn("saved", self.call(source="status"))

    def test_unknown_submission(self):
        with patch.object(cli.Client, "submit", side_effect=TimeoutError):
            self.call(code=2)
        self.assertIn("待核实", self.call("--overwrite", code=2))
        self.assertFalse(self.calls)

    def test_external_output_and_overlap(self):
        out = self.root / "result"
        out.mkdir()
        text = out / "第一讲.1.txt"
        text.write_text("preserve")
        self.call("-o", str(out), code=2)
        self.assertEqual(text.read_text(), "preserve")
        self.call("-o", str(self.src / "result"), code=1)
        self.assertFalse(self.calls)
        self.call("-o", str(out), "--overwrite")
        self.assertEqual(text.read_text(encoding="utf8").strip(), "你好")

    def test_duplicate_stems(self):
        self.audio.with_suffix(".mp4").touch()
        self.assertIn("重名", self.call(code=1))
        self.assertFalse(self.out.exists())

    def test_one_prepared_file_and_one_remote_request(self):
        self.audio.unlink()
        for name in ("a", "b", "c"):
            (self.src / (name + ".mp4")).write_bytes(b"source")
        second = threading.Event()

        def encode(*args):
            result = self.encode(*args)
            if self.encodes == 2:
                second.set()
            return result

        def request(method, url, **kw):
            if method == "GET" and url.endswith("/saved") and self.calls == ["POST"]:
                self.assertTrue(second.wait(3))
                self.assertEqual(self.encodes, 2)
                self.assertEqual(len(list((self.out / ".asr/audio").iterdir())), 2)
            return self.http(method, url, **kw)

        with (
            patch.object(cli.asr_media, "extract", encode),
            patch.object(cli.Client, "request", side_effect=request),
        ):
            self.call()
        self.assertEqual(self.calls, ["POST", "GET", "DELETE"] * 3)
        self.assertFalse(list((self.out / ".asr/audio").iterdir()))

    def test_unready_does_not_prepare_or_submit(self):
        with patch.object(
            cli.Client,
            "request",
            return_value=(200, b'{"status":"ok","readiness":false}', ""),
        ) as request:
            self.call(code=1)
            request.assert_called_once_with("GET", "/health", timeout=10)
        self.assertFalse(self.calls)

    def test_explicit_cancel(self):
        with patch.object(
            cli.Client,
            "request",
            return_value=(202, b'{"task_id":"abc","status":"cancelling"}', ""),
        ) as request:
            self.assertIn("cancelling", self.call("abc", source="cancel"))
            request.assert_called_once_with("POST", "/v1/asr/tasks/abc/cancel")

    def test_failed_upload_keeps_cache_for_restart(self):
        video = self.src / "broken.mp4"
        video.write_bytes(b"video")
        with patch.object(cli.Client, "submit", side_effect=ConnectionRefusedError):
            self.call(source=video, code=2)
        self.call(source=video)
        self.assertEqual(self.encodes, 1)
        self.assertEqual(video.read_bytes(), b"video")
