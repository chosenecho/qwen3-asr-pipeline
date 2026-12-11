"""End to end with real media tools and an isolated loopback ASR fixture."""
import http.server
import json
import os
import shutil
import subprocess
import sys
import tempfile
import threading
import unittest
from pathlib import Path


@unittest.skipUnless(shutil.which("ffmpeg") and shutil.which("ffprobe"), "requires media tools")
class Cli(unittest.TestCase):
    def test_extract_to_loopback(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp).resolve()
            script = root/"asr_pipeline.py"
            shutil.copyfile(Path(__file__).resolve().parents[1]/script.name, script)
            media = root/"lecture.v2.mp4"
            subprocess.run(["ffmpeg", "-v", "error", "-f", "lavfi", "-i", "sine=duration=1",
                            "-c:a", "aac", str(media)], check=True)
            seen = []

            class Stub(http.server.BaseHTTPRequestHandler):
                def log_message(self, *args):
                    pass

                def do_POST(self):
                    seen.append((self.path, self.rfile.read(int(self.headers["Content-Length"]))))
                    self.send_response(200)
                    self.send_header("Content-type", "application/json")
                    self.end_headers()
                    self.wfile.write(b'{"segments":[{"start":0,"end":1,"text":"ok"}]}')

            env = {k:v for k,v in os.environ.items() if not k.startswith("ASR_")}
            env["NO_PROXY"] = "*"
            def run(*args):
                result = subprocess.run([sys.executable, str(script), *args], cwd=root, env=env,
                                        capture_output=True, timeout=45)
                self.assertEqual(result.returncode, 0, result.stderr)
                return result.stdout

            with http.server.ThreadingHTTPServer(("127.0.0.1", 0), Stub) as server:
                thread = threading.Thread(target=server.serve_forever, daemon=True)
                thread.start()
                try:
                    url = f"http://127.0.0.1:{server.server_port}"
                    for preset, ext in [("copy", "m4a"), ("opus", "opus"), ("wav", "wav"), ("asr-mp3", "mp3")]:
                        run("extract", media.name, "--group", "g", "--preset", preset)
                        audio = root/f"data/audio-v2/g/lecture.v2.{ext}"
                        self.assertGreater(audio.stat().st_size, 0)
                        run("transcribe", "--url", url, "--save-json", "--include-words")
                        self.assertEqual(seen[-1][0], "/v1/asr/transcribe")
                        self.assertIn(audio.read_bytes(), seen[-1][1])
                        self.assertIn(b"include_words", seen[-1][1])
                    run("transcribe", "--url", url, "--save-json", "--include-words")
                    self.assertEqual(len(seen), 4)
                    folder = root/"data/transcripts-v2/g"
                    self.assertEqual(sorted(p.name for p in folder.iterdir()),
                                     ["lecture.v2.json", "lecture.v2.srt", "lecture.v2.txt"])
                    self.assertEqual((folder/"lecture.v2.txt").read_text(), "ok\n")
                    self.assertIn("00:00:01,000", (folder/"lecture.v2.srt").read_text())
                    self.assertEqual(json.loads((folder/"lecture.v2.json").read_text())["segments"][0]["text"], "ok")
                    self.assertEqual(json.loads(run("list", "--json"))[0]["asr_status"], "done")
                    self.assertEqual(json.loads(run("status", "--json"))["groups"][0]["total"], 1)
                finally:
                    server.shutdown()
                    thread.join()
