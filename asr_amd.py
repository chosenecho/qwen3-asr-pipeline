"""Manage the existing LAN pc queue and a private per-invocation SSH forward."""

import base64
import contextlib
import json
import queue
import re
import shutil
import socket
import subprocess
import sys
import threading
import time

import asr_pipeline as core
from asr_m5 import Client

SSH = [
    "ssh",
    "-T",
    "-o",
    "BatchMode=yes",
    "-o",
    "ConnectTimeout=5",
    "-o",
    "ServerAliveInterval=5",
    "-o",
    "ServerAliveCountMax=2",
    "-o",
    "ExitOnForwardFailure=yes",
]
HOST = "pc-gpu"
WORKER = "bash /opt/qasr-m5/deploy/amd-worker.sh"
JOB = r"\d{8}-\d{6}-[a-f0-9]{6}"
IDENTITY = "http://127.0.0.1:18765"

# Runs in WSL for the lifetime of the SSH connection. Serialize admission,
# then share a lease until disconnect. Upgrade before stopping an owned job.
REMOTE = """
import fcntl, json, socket, sqlite3, sys
from pathlib import Path
from contextlib import closing

root = Path('/opt/qasr-m5')
data = root / 'data/amd'
gate = open('/run/qasr-pipeline-gate', 'a')
lease = open('/run/qasr-pipeline-users', 'a')
fcntl.flock(gate, fcntl.LOCK_EX)
fcntl.flock(lease, fcntl.LOCK_SH)
def listening():
    with socket.socket() as sock:
        sock.settimeout(1)
        return sock.connect_ex(('127.0.0.1',18765)) == 0
print(json.dumps([listening(), (root/'api.key').read_text().strip()]))
if input() != 'admit':
    sys.exit()
gate.close()
print('ready')
action = input()
while action == 'probe':
    print('listening' if listening() else 'loading')
    action = input()
if action == 'release':
    fcntl.flock(lease, fcntl.LOCK_EX | fcntl.LOCK_NB)
    with closing(sqlite3.connect('file:/opt/qasr-m5/data/amd/tasks.db?mode=ro', uri=True)) as db:
        pending = db.execute("SELECT 1 FROM tasks WHERE status NOT IN ('failed','completed','cancelled') LIMIT 1").fetchone()
    connected = any(line.split()[1].endswith(':%04X' % 18765) and line.split()[3] not in ('0A','06')
                    for line in Path('/proc/net/tcp').read_text().splitlines()[1:])
    if not pending and not connected and not any((data/'inputs').iterdir()):
        print('exclusive')
        sys.stdin.readline()
"""


def command(*args):
    if args[0] == "pc":
        args = (shutil.which("pc") or "pc", *args[1:])
    try:
        result = subprocess.run(args, capture_output=True, timeout=20, check=False)
    except (OSError, subprocess.TimeoutExpired) as exc:
        raise RuntimeError("无法连接算力机，请检查 pc、SSH 和网络") from exc
    if result.returncode:
        detail = result.stderr.decode(errors="replace").strip()[-300:]
        raise RuntimeError(f"pc {args[1]} 执行失败 {detail}")
    return result.stdout.decode(errors="replace").strip()


def finished(state):
    return state.isdecimal() or state in ("stopped", "interrupted", "failed")


def jobs():
    status = command("pc", "status")
    if not status:
        raise RuntimeError("算力机状态未知")
    active = {}
    for line in command("pc", "jobs").splitlines():
        row = line.split()
        if len(row) != 2 or not re.fullmatch(JOB, row[0]):
            raise RuntimeError("无法确认算力机队列")
        job, state = row
        if not finished(state):
            active[job] = state
    # pc jobs only lists the latest 30 entries.
    for job in re.findall(f"compute-job-({JOB})", status):
        active.setdefault(job, "unknown")
    return active


class Tunnel:
    def __init__(self):
        self.process = None
        self.lines = queue.Queue()
        self.admitted = False

    def alive(self):
        return self.process is not None and self.process.poll() is None

    def admit(self):
        if self.signal(b"admit") != b"ready":
            raise ConnectionError("SSH 隧道未就绪")
        self.admitted = True

    def open(self):
        with socket.socket() as sock:
            sock.bind(("127.0.0.1", 0))
            self.url = f"http://127.0.0.1:{sock.getsockname()[1]}"
            forward = f"127.0.0.1:{sock.getsockname()[1]}:127.0.0.1:18765"
        code = base64.b64encode(REMOTE.encode()).decode()
        remote = f"""wsl.exe -d Ubuntu -u root -- python3 -u -c "import base64;exec(base64.b64decode('{code}'))" """
        self.process = subprocess.Popen(
            [*SSH, "-L", forward, HOST, remote],
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=subprocess.DEVNULL,
        )
        threading.Thread(target=self.read, daemon=True).start()
        try:
            listening, key = json.loads(self.receive())
        except ValueError:
            raise RuntimeError("无法读取算力机服务状态") from None
        if (
            not isinstance(listening, bool)
            or not isinstance(key, str)
            or not key
            or not key.isascii()
            or not key.isprintable()
        ):
            raise RuntimeError("算力机鉴权配置无效")
        return listening, key

    def read(self):
        try:
            for line in self.process.stdout:
                self.lines.put(line.strip())
        finally:
            self.lines.put(b"")

    def receive(self):
        try:
            line = self.lines.get(timeout=20)
        except queue.Empty:
            raise ConnectionError("SSH 隧道响应超时") from None
        if not line:
            raise ConnectionError("SSH 隧道已关闭或服务仍有其他使用者")
        return line

    def signal(self, message):
        self.process.stdin.write(message + b"\n")
        self.process.stdin.flush()
        return self.receive()

    def close(self):
        if self.process is None or self.process.stdin.closed:
            return
        with contextlib.suppress(OSError):
            self.process.stdin.close()
        try:
            self.process.wait(timeout=3)
        except subprocess.TimeoutExpired:
            self.process.kill()
            self.process.wait()
        self.process.stdout.close()


class Managed:
    def __init__(self):
        self.tunnel = Tunnel()
        self.owned = None
        self.stale = False

    def start(self, allow_start):
        listening, key = self.tunnel.open()
        active = jobs()
        if listening:
            print("复用算力机 M5 服务")
        elif not allow_start:
            raise RuntimeError("算力机 M5 服务未运行")
        elif active:
            raise RuntimeError("算力机队列已有作业，未提交新作业")
        else:
            job = command("pc", "run", WORKER)
            if not re.fullmatch(JOB, job):
                raise RuntimeError("启动结果待核实，请检查 pc jobs")
            self.owned = job
            print(f"启动算力机 M5 服务 {job}", flush=True)
        self.tunnel.admit()
        return key

    def reconnect(self):
        # Keep the shared lease until the replacement has one. A failed
        # admission may still hold the gate, so close that session first.
        old = self.tunnel
        if not old.admitted:
            old.close()
        replacement = Tunnel()
        try:
            _, key = replacement.open()
            replacement.admit()
        except BaseException:
            replacement.close()
            raise
        self.tunnel = replacement
        self.stale = False
        old.close()
        return key

    def ensure(self, http):
        if not self.stale and self.tunnel.alive():
            return
        try:
            key = self.reconnect()
        except (RuntimeError, OSError) as exc:
            raise ConnectionRefusedError("SSH 隧道暂不可用") from exc
        http.base_url = self.tunnel.url
        http.headers["Authorization"] = "Bearer " + key

    def release(self):
        if not self.owned:
            return
        try:
            # The worker may hang loading the model before /health exists.
            # Only job ownership and the remote exclusivity checks authorize stop.
            active = jobs()
            if not active and finished(command("pc", "state", self.owned)):
                return
            if set(active) == {self.owned} and active[self.owned] in (
                "running",
                "queued",
                "active",
                "activating",
            ):
                if self.stale or not self.tunnel.admitted or not self.tunnel.alive():
                    self.reconnect()
                if self.tunnel.signal(b"release") == b"exclusive":
                    command("pc", "stop", self.owned)
                    print("已释放本次启动的算力机服务")
                    return
        except (RuntimeError, OSError):
            pass
        print(
            f"无法确认独占及队列空闲，保留算力机作业 {self.owned}，请用 pc jobs 核实",
            file=sys.stderr,
        )

    @contextlib.contextmanager
    def session(self, args, stop):
        try:
            key = self.start(args.input != "cancel")
            ep = core.AsrEndpointConfig("amd", IDENTITY, key, {}, True)
            client = Client(ep, args, stop, managed=self)
            with client.http:
                if self.owned:
                    self.wait_ready(client)
                yield client
        finally:
            try:
                self.release()
            finally:
                self.tunnel.close()

    def wait_ready(self, client):
        deadline = time.monotonic() + 180
        while time.monotonic() < deadline:
            try:
                # M5 binds its port only after loading the model. Probe on
                # the remote side so a normal cold start keeps the same SSH.
                self.ensure(client.http)
                if self.tunnel.signal(b"probe") == b"listening":
                    client.health_once()
                    return
            except core.AsrHttpError as exc:
                if exc.status != 503:
                    raise
            except OSError:
                self.stale = True
            if command("pc", "state", self.owned) not in (
                "running",
                "active",
                "activating",
                "queued",
            ):
                raise RuntimeError("算力机服务启动失败，请检查 pc logs " + self.owned)
            time.sleep(2)
        raise RuntimeError("算力机服务启动超时")
