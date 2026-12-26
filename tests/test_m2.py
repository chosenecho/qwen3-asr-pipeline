import hashlib
import http.server
import json
import shutil
import subprocess
import tempfile
import threading
import unittest
from pathlib import Path
from unittest.mock import patch

import asr_cli
import asr_media
import asr_pipeline as core
from asr_m5 import Client


class Transfer(unittest.TestCase):
    def test_multipart_is_bounded_and_reuses_connection(self):
        peers = []
        body_lengths = []

        class Handler(http.server.BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"

            def log_message(self, *args):
                pass

            def reply(self, payload):
                peers.append(self.client_address)
                body = json.dumps(payload).encode()
                self.send_response(200)
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)

            def do_GET(self):
                self.reply({"status": "ok", "readiness": True})

            def do_POST(self):
                size = int(self.headers["Content-Length"])
                data = self.rfile.read(size)
                body_lengths.append(data.count(b"z"))
                self.reply({"task_id": "id"})

        with tempfile.TemporaryDirectory() as tmp:
            server = self.enterContext(
                http.server.ThreadingHTTPServer(("127.0.0.1", 0), Handler)
            )
            thread = threading.Thread(target=server.serve_forever, daemon=True)
            thread.start()
            self.addCleanup(thread.join, 3)
            self.addCleanup(server.shutdown)
            source = Path(tmp) / "sample.wav"
            source.write_bytes(b"z" * (2**21))
            endpoint = core.resolve_asr_endpoint(
                url=f"http://127.0.0.1:{server.server_port}"
            )
            client = Client(
                endpoint, asr_cli.parser().parse_args([str(source)]), threading.Event()
            )
            read_sizes = []
            with client.http, source.open("rb") as f:
                real = f.read

                def bounded(n=-1):
                    self.assertTrue(0 < n <= 256 * 1024)
                    read_sizes.append(n)
                    return real(n)

                client.health()
                with (
                    patch.object(f, "read", bounded),
                    patch.object(Path, "open", return_value=f),
                ):
                    self.assertEqual(client.submit(source), "id")
            self.assertGreater(len(read_sizes), 1)
            self.assertEqual(body_lengths, [2**21])
            self.assertEqual(len(peers), 2)
            self.assertEqual(peers[0], peers[1])

    def test_duration_limit(self):
        for duration in [28800, 28800.01]:
            response = subprocess.CompletedProcess(
                [],
                0,
                stdout=json.dumps(
                    {"streams": [{"codec_name": "aac", "duration": duration}]}
                ),
            )
            with patch.object(subprocess, "run", return_value=response):
                if duration > 28800:
                    with self.assertRaisesRegex(ValueError, "8 小时"):
                        asr_media.probe("x")
                else:
                    info = asr_media.probe("x")
                    self.assertEqual((info.codec, info.seconds), ("aac", 28800))

    @unittest.skipUnless(
        shutil.which("ffmpeg") and shutil.which("ffprobe"), "FFmpeg required"
    )
    def test_copy_flac_and_size_limit(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            for i, (codec, mode) in enumerate([("aac", "copy"), ("pcm_s16le", "flac")]):
                path = root / f"{i}.mkv"
                subprocess.run(
                    [
                        "ffmpeg",
                        "-v",
                        "error",
                        "-f",
                        "lavfi",
                        "-i",
                        "sine=duration=2",
                        "-c:a",
                        codec,
                        str(path),
                    ],
                    check=True,
                )
                digest = hashlib.sha256(path.read_bytes()).digest()
                row = {
                    "id": i,
                    "video_path": str(path),
                    "source_fingerprint": core.stamp(path),
                    "asr_task_id": None,
                    "audio_path": None,
                }
                prepared = asr_media.prepare(row, root / "audio")
                out, actual, seconds = prepared.path, prepared.preset, prepared.seconds
                self.assertEqual(actual, mode)
                self.assertAlmostEqual(seconds, 2, delta=0.1)
                self.assertEqual(
                    asr_media.probe(out).codec, codec if mode == "copy" else "flac"
                )
                with (
                    patch.object(asr_media, "MAX_BYTES", 1024),
                    self.assertRaisesRegex(ValueError, "500 MiB"),
                ):
                    asr_media.prepare(row, root / "small")
                self.assertFalse(list((root / "small").iterdir()))
                self.assertEqual(hashlib.sha256(path.read_bytes()).digest(), digest)
