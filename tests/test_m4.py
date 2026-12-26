"""Exercise the real CLI and HTTPX client without SSH, pc or a GPU."""

import io
import os
import sqlite3
import sys
import tempfile
import threading
import unittest
from contextlib import redirect_stderr, redirect_stdout
from pathlib import Path
from unittest.mock import Mock, patch

import httpx

import asr_amd as amd
import asr_cli as cli

OWN = "20261222-234803-195354"
OTHER = "20261222-215049-26968b"
OK = {"status": "ok", "backend": "amd", "readiness": True}


class ManagedTests(unittest.TestCase):
    def setUp(self):
        self.output = io.StringIO()
        self.enterContext(redirect_stdout(self.output))
        self.enterContext(redirect_stderr(self.output))
        self.enterContext(
            patch.dict(os.environ, ASR_ENDPOINT="amd", ASR_AMD_BASE_URL="")
        )
        self.args = cli.parser().parse_args(["health"])
        self.listening = False
        self.loading = 0
        self.active = {}
        self.exclusive = True
        self.stops = []
        self.tunnels = []
        self.requests = []
        self.responses = []
        self.pc = self.enterContext(
            patch.object(amd, "command", side_effect=self.command)
        )
        self.enterContext(
            patch.object(amd.Tunnel, "open", autospec=True, side_effect=self.open)
        )
        self.enterContext(
            patch.object(amd.Tunnel, "signal", autospec=True, side_effect=self.signal)
        )
        self.enterContext(
            patch.object(httpx.Client, "send", autospec=True, side_effect=self.send)
        )
        self.clock = self.enterContext(patch.object(amd, "time"))
        self.clock.monotonic.return_value = 1
        self.addCleanup(self.check_closed)

    def check_closed(self):
        for tunnel in self.tunnels:
            tunnel.process.stdin.close.assert_called()
            tunnel.process.wait.assert_called()
        self.assertNotIn("fixture-secret", self.output.getvalue())

    def command(self, program, action, *args):
        self.assertEqual(program, "pc")
        if action == "status":
            return "running"
        if action == "jobs":
            return "\n".join(f"{job} {state}" for job, state in self.active.items())
        if action == "run":
            self.assertEqual(args, (amd.WORKER,))
            self.assertFalse(self.active)
            self.active[OWN] = "running"
            return OWN
        self.assertEqual(args, (OWN,))
        if action == "state":
            return self.active.get(OWN, "1")
        self.assertEqual(action, "stop")
        self.stops.append(args[0])
        self.active[OWN] = "stopped"
        return ""

    def open(self, tunnel):
        self.tunnels.append(tunnel)
        tunnel.process = Mock()
        tunnel.process.stdin.closed = False
        tunnel.process.poll.return_value = None
        tunnel.url = f"http://127.0.0.1:{21000 + len(self.tunnels)}"
        return self.listening, f"fixture-secret-{len(self.tunnels)}"

    def signal(self, tunnel, message):
        if message == b"admit":
            return b"ready"
        if message == b"probe":
            if self.loading:
                self.loading -= 1
                return b"loading"
            return b"listening"
        self.assertEqual(message, b"release")
        if not self.exclusive:
            raise ConnectionError("busy")
        return b"exclusive"

    def send(self, client, request, **kwargs):
        self.requests.append(request)
        response = self.responses.pop(0) if self.responses else OK
        if isinstance(response, Exception):
            raise response
        return httpx.Response(200, request=request, json=response)

    def session(self):
        return cli.session(self.args, threading.Event())

    def test_cold_start_and_release(self):
        self.loading = 2
        self.assertEqual(cli.main(["health"]), 0)
        self.assertEqual(self.clock.sleep.call_count, 2)
        self.assertEqual(len(self.tunnels), 1)
        self.assertEqual(self.stops, [OWN])
        self.assertTrue(
            all(r.method == "GET" and r.url.path == "/health" for r in self.requests)
        )

    def test_reuse_is_never_stopped(self):
        self.listening = True
        self.active[OTHER] = "running"
        self.assertEqual(cli.main(["health"]), 0)
        self.assertFalse(self.stops)
        self.assertEqual(self.active, {OTHER: "running"})

    def test_queue_busy_and_cancel_do_not_start(self):
        self.active[OTHER] = "queued"
        self.assertEqual(cli.main(["health"]), 1)
        self.active.clear()
        self.assertEqual(cli.main(["cancel", "abc"]), 1)
        self.assertFalse(self.active)
        self.assertFalse(self.requests)

    def test_offline(self):
        with patch.object(amd.Tunnel, "open", side_effect=ConnectionError("offline")):
            self.assertEqual(cli.main(["health"]), 1)
        self.pc.assert_not_called()

    def test_timeout_releases_exclusive_job_before_ready(self):
        self.clock.monotonic.side_effect = [0, 1, 181]
        self.responses = [httpx.ReadTimeout("warming up")]
        self.assertEqual(cli.main(["health"]), 1)
        self.assertIn("启动超时", self.output.getvalue())
        self.assertEqual(self.stops, [OWN])

    def test_timeout_while_model_is_loading(self):
        self.clock.monotonic.side_effect = [0, 1, 181]
        self.loading = 1
        self.assertEqual(cli.main(["health"]), 1)
        self.assertFalse(self.requests)
        self.assertEqual(self.stops, [OWN])

    def test_already_exited_worker_not_stopped_again(self):
        with self.session():
            self.active[OWN] = "1"
        self.assertFalse(self.stops)
        self.assertNotIn("保留算力机作业", self.output.getvalue())

    def test_release_recovers_dead_control_channel(self):
        with self.session():
            self.tunnels[0].process.poll.return_value = 1
        self.assertEqual(len(self.tunnels), 2)
        self.assertEqual(self.stops, [OWN])

    def test_startup_failure_shared_job_kept(self):
        self.exclusive = False
        self.responses = [{"status": "ok", "readiness": False}]
        self.assertEqual(cli.main(["health"]), 1)
        self.assertFalse(self.stops)
        self.assertIn("保留算力机作业", self.output.getvalue())

    def test_interrupted_session_with_pending_tasks_kept(self):
        with self.assertRaises(KeyboardInterrupt), self.session():
            self.exclusive = False
            raise KeyboardInterrupt
        self.assertFalse(self.stops)

    def test_other_job_or_unknown_queue_prevents_stop(self):
        with self.session():
            self.active[OTHER] = "queued"
        self.assertFalse(self.stops)
        self.active.clear()
        with self.session():
            self.pc.side_effect = RuntimeError("lost queue")
        self.assertFalse(self.stops)

    def test_broken_forward_with_live_process_retries_same_id(self):
        self.listening = True
        self.responses = [
            httpx.RemoteProtocolError("channel closed"),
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
        ]
        with self.session() as client:
            client.wait = Mock(return_value=False)
            client.poll("saved", Mock(), 1)
            self.assertEqual(client.ep.base_url, amd.IDENTITY)
        self.assertEqual(len(self.tunnels), 2)
        self.assertEqual([r.url.port for r in self.requests], [21001, 21002])
        for i, req in enumerate(self.requests, 1):
            self.assertEqual(req.url.path, "/v1/asr/tasks/saved")
            self.assertEqual(req.method, "GET")
            self.assertEqual(req.headers["Authorization"], f"Bearer fixture-secret-{i}")

    def test_dead_process_and_failed_reconnect_recover(self):
        self.listening = True
        with self.session() as client:
            client.wait = Mock(return_value=False)
            self.tunnels[0].process.poll.return_value = 1
            attempt = 0

            def reopen(tunnel):
                nonlocal attempt
                attempt += 1
                info = self.open(tunnel)
                if attempt == 1:
                    raise ConnectionError("offline")
                return info

            with patch.object(amd.Tunnel, "open", new=reopen):
                client.health()
        self.assertEqual(len(self.tunnels), 3)
        self.assertEqual(self.requests[0].url.port, 21003)

    def test_ambiguous_post_never_replayed(self):
        self.listening = True
        self.responses = [httpx.ReadTimeout("lost response")]
        with self.session() as client, self.assertRaises(TimeoutError):
            client.submit(Path(__file__))
        self.assertEqual([r.method for r in self.requests], ["POST"])

    def test_manual_endpoints_and_preview_skip_ssh(self):
        self.assertEqual(cli.main(["health", "--url", "http://example.test"]), 0)
        with patch.dict(os.environ, ASR_AMD_BASE_URL="http://manual.test"):
            self.assertEqual(cli.main(["health"]), 0)
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "clip.wav"
            path.touch()
            self.assertEqual(cli.main([str(path), "--dry-run"]), 0)
        self.assertFalse(self.tunnels)
        self.pc.assert_not_called()


class RemoteGuardTests(unittest.TestCase):
    def run_guard(self, status, *, connected=False, uploading=False):
        # Execute the actual WSL helper against SQLite, replacing only host I/O.
        db = sqlite3.connect(":memory:")
        self.addCleanup(db.close)
        db.execute("CREATE TABLE tasks(status TEXT)")
        db.execute("INSERT INTO tasks VALUES (?)", (status,))
        tcp = "header\n0: 0100007F:494D 00000000:0000 " + ("01" if connected else "0A")
        locks = Mock(LOCK_SH=1, LOCK_EX=2, LOCK_NB=4)
        log = io.StringIO()
        with (
            patch.dict(sys.modules, fcntl=locks),
            patch("builtins.open", side_effect=[io.StringIO(), io.StringIO()]),
            patch("socket.socket") as sock,
            patch("sqlite3.connect", return_value=db),
            patch.object(Path, "read_text", side_effect=["fixture", tcp]),
            patch.object(
                Path, "iterdir", return_value=iter(["file"] if uploading else [])
            ),
            patch("sys.stdin", io.StringIO("admit\nprobe\nprobe\nrelease\n")),
            redirect_stdout(log),
        ):
            sock.return_value.__enter__.return_value.connect_ex.side_effect = [1, 1, 0]
            exec(amd.REMOTE, {})  # noqa: S102 - constant helper from asr_amd, no external code
        self.assertEqual(locks.flock.call_args.args[1], locks.LOCK_EX | locks.LOCK_NB)
        self.assertEqual(
            log.getvalue().splitlines()[1:4], ["ready", "loading", "listening"]
        )
        return "exclusive" in log.getvalue()

    def test_idle_after_terminal_task(self):
        self.assertTrue(self.run_guard("completed"))

    def test_remote_work_or_connection_blocks_release(self):
        for status in ("queued", "processing", "cancelling", "unknown"):
            with self.subTest(status=status):
                self.assertFalse(self.run_guard(status))
        self.assertFalse(self.run_guard("completed", connected=True))
        self.assertFalse(self.run_guard("completed", uploading=True))
