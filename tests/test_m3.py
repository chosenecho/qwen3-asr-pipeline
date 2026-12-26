import io
import itertools
import json
import os
from pathlib import Path
from unittest.mock import patch

import test_asr_cli

import asr_cli as cli
import asr_pipeline as core
from asr_progress import Display


class Recovery(test_asr_cli.CommandFixture):
    def scripted(self, responses):
        real = cli.connect
        self.waits = []

        def connect(args, stop):
            client = real(args, stop)
            client.wait = self.waits.append
            return client

        def request(method, url, **kw):
            if responses and method == responses[0][0]:
                _, response = responses.pop(0)
                if isinstance(response, Exception):
                    raise response
                return 200, json.dumps(response).encode(), ""
            return self.http(method, url, **kw)

        self.enterContext(patch.object(cli, "connect", connect))
        self.enterContext(patch.object(cli.Client, "request", side_effect=request))

    def test_retry_and_progress_restart(self):
        responses = [
            ("GET", ConnectionRefusedError()),
            ("POST", ConnectionRefusedError()),
            ("GET", TimeoutError()),
            ("GET", core.AsrHttpError(503, "offline", 4)),
        ]
        responses.extend(
            ("GET", {"task_id": "saved", "status": status, "progress": f})
            for status, f in [("processing", 0.7), ("queued", 0), ("processing", 0.5)]
        )
        self.scripted(responses)
        with patch("asr_progress.time") as clock:
            clock.monotonic.side_effect = itertools.count()
            log = self.call()
        self.assertEqual(self.waits, [1, 1, 1, 4, 2, 2, 2])
        self.assertEqual(self.calls, ["POST", "GET", "DELETE"])
        self.assertIn("重试", log)
        self.assertIn("文件剩余", log)
        self.assertIn("批次剩余", log)

    def test_timeout_after_post_blocks_overwrite(self):
        self.scripted(
            [("GET", {"status": "ok", "readiness": True}), ("POST", TimeoutError())]
        )
        self.assertIn("提交待核实", self.call(code=2))
        self.call("--overwrite", code=2)
        self.assertFalse(self.waits)
        self.assertFalse(self.calls)

    def test_invalid_submit_pauses_without_sending_next_file(self):
        (self.src / "a.wav").write_bytes(b"new")
        self.scripted(
            [("GET", {"status": "ok", "readiness": True}), ("POST", {"id": 7})]
        )
        log = self.call(code=2)
        self.assertIn("提交待核实", log)
        self.assertIn("未处理 1", log)
        self.assertFalse(self.calls)

    def test_silence_is_a_valid_result(self):
        self.scripted(
            [
                ("GET", {"status": "ok", "readiness": True}),
                (
                    "GET",
                    {
                        "task_id": "saved",
                        "status": "completed",
                        "completed_at": 1700000000,
                        "result": {
                            "model": "Qwen3-ASR",
                            "duration_sec": 1,
                            "text": "",
                            "segments": [],
                            "words": [],
                        },
                    },
                ),
            ]
        )
        self.call()
        self.assertEqual((self.out / "第一讲.1.srt").read_text().strip(), "")
        self.assertIn("跳过", self.call("--dry-run"))

    def test_exhausted_wait_preserves_id_and_resumes_first(self):
        responses = [("GET", {"status": "ok", "readiness": True})]
        responses.extend(("GET", ConnectionError()) for _ in range(6))
        self.scripted(responses)
        self.assertIn("保留任务 saved", self.call(code=2))
        self.assertEqual(self.waits, [1, 2, 4, 8, 16])
        (self.src / "a.wav").write_bytes(b"new")
        self.call()
        self.assertEqual(self.calls, ["POST", "GET", "DELETE", "POST", "GET", "DELETE"])

    def test_missing_id_does_not_reupload(self):
        self.scripted(
            [
                ("GET", {"status": "ok", "readiness": True}),
                ("GET", core.AsrHttpError(404, "missing")),
            ]
        )
        self.assertIn("请核实", self.call(code=2))
        self.call("--overwrite", code=2)
        self.call()
        self.assertEqual(self.calls, ["POST", "GET", "DELETE"])

    def test_malformed_poll_never_publishes_or_drops_task(self):
        bad = [
            None,
            {"task_id": "other", "status": "failed"},
            {"task_id": "saved", "status": "unknown"},
            {"task_id": "saved", "status": "processing", "progress": 2},
        ]
        responses = []
        for payload in bad:
            responses.extend(
                [("GET", {"status": "ok", "readiness": True}), ("GET", payload)]
            )
        self.scripted(responses)
        for _ in bad:
            self.call(code=2)
            self.assertFalse(list(self.out.glob("*.txt")))
            self.assertIn("saved", self.call(source="status"))
        self.call()
        self.assertEqual(self.calls, ["POST", "GET", "DELETE"])

    def test_partial_write_recovers_same_task(self):
        replace = os.replace

        def fail(src, dest):
            if str(dest).endswith(".srt") and Path(dest).parent == self.out:
                raise OSError("disk full")
            return replace(src, dest)

        with patch.object(os, "replace", side_effect=fail):
            self.assertIn("disk full", self.call(code=2))
        self.assertIn("writing", self.call(source="status"))
        self.assertFalse(list(self.out.glob("*.tmp")))
        self.call()
        self.assertEqual(self.calls, ["POST", "GET"])
        self.assertIn("跳过", self.call("--dry-run"))

    def test_exit_after_files_written(self):
        with patch("asr_delivery._commit", side_effect=KeyboardInterrupt):
            self.call(code=130)
        self.call()
        self.assertEqual(self.calls, ["POST", "GET"])
        self.call("-o", str(self.out), source="cleanup")
        self.assertEqual(self.calls, ["POST", "GET", "DELETE"])

    def test_one_failure_does_not_stop_batch(self):
        (self.src / "a.wav").write_bytes(b"other")
        self.scripted(
            [
                ("GET", {"status": "ok", "readiness": True}),
                ("GET", {"task_id": "saved", "status": "failed", "error": "codec"}),
            ]
        )
        log = self.call(code=2)
        self.assertIn("文件失败 codec", log)
        self.assertIn("完成 1", log)
        self.assertEqual(self.calls, ["POST", "POST", "GET", "DELETE"])

    def test_terminal_progress(self):
        with (
            patch("sys.stdout", new_callable=io.StringIO) as stream,
            patch.dict(os.environ, TERM="xterm"),
            patch.object(stream, "isatty", return_value=True),
        ):
            display = Display(2)
            with display.bars:
                display.begin("[test].wav")
                display.ready(120, False)
                display.since -= 10
                display.update("processing", 0.5)
                display.end(True)
        self.assertIn("6.0×", stream.getvalue())
        self.assertIn("50%", stream.getvalue())
