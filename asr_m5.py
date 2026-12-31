"""M5-only HTTP transport. One connection pool for the whole CLI invocation."""

import hashlib
import json
import uuid
from concurrent.futures import ThreadPoolExecutor
import time
from urllib.parse import quote

import httpx

import asr_pipeline as core

# Rollout gate applies only to new submissions. Recovery uses the frozen request.
ACCEPT_PARTIAL = True


def negotiated(health):
    caps = health.get("capabilities")
    return (
        ACCEPT_PARTIAL
        and health.get("api_version") == "5.2"
        and isinstance(caps, dict)
        and caps.get("partial_alignment") is True
    )


def task_envelope(raw, task_id):
    """Check transport identity only. Keep raw untouched for future staging."""
    payload = json.loads(raw)
    if not isinstance(payload, dict) or payload.get("task_id") != task_id:
        raise core.AsrProtocolError("响应任务 ID 不匹配")
    return payload


def validate_result(payload):
    """Existing M5 writer. Offline v1 conversion has stricter requirements."""
    result = payload.get("result")
    if not isinstance(result, dict) or not isinstance(result.get("text"), str):
        raise core.AsrProtocolError("缺少转录结果或正文")
    for key in ("segments", "words"):
        items = result.get(key)
        if not isinstance(items, list) or bool(result["text"].strip()) != bool(items):
            raise core.AsrProtocolError(f"缺少 {key} 时间戳")
        for item in items:
            if (
                not isinstance(item, dict)
                or not isinstance(item.get("text"), str)
                or not item["text"].strip()
            ):
                raise core.AsrProtocolError(f"{key} 内容无效")
            start, end = item.get("start"), item.get("end")
            if (
                type(start) not in (int, float)
                or type(end) not in (int, float)
                or not 0 <= start <= end < float("inf")
            ):
                raise core.AsrProtocolError(f"{key} 时间戳无效")
    text = result["text"].replace("\r\n", "\n").replace("\r", "\n")
    return text, core._build_srt(result["segments"], text), payload


class Client(core.AsrClient):
    def __init__(self, endpoint, args, stop, *, managed=None):
        super().__init__(endpoint, args, stop)
        self.managed = managed
        self.report = None
        self.chunk_upload = False
        self.allow_partial_alignment = False
        self.alignment_conflict = False
        headers = dict(endpoint.headers)
        if endpoint.api_key:
            headers["Authorization"] = "Bearer " + endpoint.api_key
        self.http = httpx.Client(
            base_url=managed.tunnel.url if managed else endpoint.base_url,
            trust_env=managed is None,
            headers=headers,
            timeout=args.timeout,
        )

    def request(self, method, route, **kwargs):
        if self.managed:
            self.managed.ensure(self.http)
        try:
            response = self.http.request(method, route, **kwargs)
        except httpx.HTTPError as exc:
            # ssh can stay alive after its forwarded channel breaks. Rebuild
            # before the next safe request, never replay a possibly sent POST.
            if self.managed and isinstance(exc, httpx.TransportError):
                self.managed.stale = True
            if isinstance(exc, (httpx.ConnectError, httpx.ConnectTimeout)):
                raise ConnectionRefusedError(str(exc)) from exc
            if isinstance(exc, httpx.TimeoutException):
                raise TimeoutError(str(exc)) from exc
            raise ConnectionError(str(exc)) from exc
        if not response.is_success:
            delay = response.headers.get("retry-after", "")
            raise core.AsrHttpError(
                response.status_code,
                f"HTTP {response.status_code} {response.text[:400]}",
                float(delay) if delay.isdecimal() else None,
            )
        return (
            response.status_code,
            response.content,
            response.headers.get("content-type", ""),
        )

    def retry(self, operation, *, submitting=False):
        for attempt in range(self.args.poll_retries + 1):
            try:
                return operation()
            except (ConnectionError, TimeoutError, core.AsrHttpError) as exc:
                # Once a POST may have reached the server, replay is unsafe.
                if submitting and not isinstance(exc, ConnectionRefusedError):
                    raise
                delay = 2**attempt
                if isinstance(exc, core.AsrHttpError):
                    if exc.status not in (408, 429) and exc.status < 500:
                        raise
                    delay = max(delay, exc.retry_after or 0)
                if attempt == self.args.poll_retries or delay > 30:
                    self.stop.set()
                    raise
                if self.report:
                    self.report.retry(delay, attempt + 1)
                if self.wait(delay):
                    raise

    def health(self):
        return self.retry(self.health_once)

    def health_once(self):
        payload = json.loads(self.request("GET", "/health", timeout=10)[1])
        if (
            not isinstance(payload, dict)
            or payload.get("status") != "ok"
            or payload.get("readiness") is not True
            or (self.managed and payload.get("backend") != "amd")
        ):
            raise RuntimeError("M5 Worker 尚未就绪")
        self.allow_partial_alignment = negotiated(payload)
        caps = payload.get("capabilities")
        self.chunk_upload = (
            isinstance(caps, dict) and caps.get("chunk_upload_v1") is True
        )
        return payload

    def submit(self, path):
        created = self.retry(lambda: self.upload(path, "tasks"), submitting=True)
        task = created.get("task_id") if isinstance(created, dict) else None
        if not isinstance(task, str) or not task.strip() or task in (".", ".."):
            raise core.AsrProtocolError("提交响应缺少有效任务 ID")
        self.alignment_conflict = (
            "allow_partial_alignment" in created
            and created["allow_partial_alignment"] is not self.allow_partial_alignment
        )
        return task

    def poll(self, task_id, db, item_id):
        route = "/v1/asr/tasks/" + quote(task_id, safe="")
        deadline = time.monotonic() + self.args.task_timeout
        while not self.stop.is_set():
            if time.monotonic() >= deadline:
                self.stop.set()
                raise RuntimeError("等待超时，重复原命令可继续")
            raw = self.retry(lambda: self.request("GET", route, timeout=30))[1]
            payload = task_envelope(raw, task_id)
            status = payload.get("status")
            if status in ("failed", "cancelled"):
                raise core.RemoteTaskFailed(str(payload.get("error") or status))
            if status == "completed":
                return raw
            if status not in ("queued", "decoding", "processing", "cancelling"):
                raise core.AsrProtocolError("任务状态无效")
            progress = payload.get("progress", 0)
            if type(progress) not in (int, float) or not 0 <= progress <= 1:
                raise core.AsrProtocolError("任务进度无效")
            db.update(item_id, progress=progress, error=None)
            if self.report:
                self.report.update(status, progress)
            self.wait(self.args.poll_interval)
        raise RuntimeError("已暂停，远程任务保留")

    def upload_chunks(self, path):
        # Per-request namespace: repeated audio and concurrent jobs never share cleanup.
        upload = uuid.uuid4().hex
        whole = hashlib.sha256()
        digests = []

        def put(block):
            digest = hashlib.sha256(block).hexdigest()
            self.retry(
                lambda: self.request("PUT", f"/parts/{upload}/{digest}", content=block)
            )
            return digest

        with path.open("rb") as audio, ThreadPoolExecutor(3) as pool:
            while True:
                blocks = [audio.read(1048576) for _ in range(3)]
                if not blocks[0]:
                    break
                for block in blocks:
                    whole.update(block)
                digests.extend(pool.map(put, filter(None, blocks)))
        params = {"suffix": path.suffix.lower(), "sha256": whole.hexdigest()}
        if self.allow_partial_alignment:
            params["allow_partial_alignment"] = "true"
        _, raw, _ = self.request(
            "POST",
            f"/assemble/{upload}",
            params=params,
            json=digests,
        )
        return task_envelope(raw, upload)

    def upload(self, path, route):
        if self.chunk_upload:
            return self.upload_chunks(path)
        # HTTPX streams multipart file handles, including Content-Length for regular files.
        fields = {"return_timestamps": "true", "include_words": "true"}
        if self.allow_partial_alignment:
            fields["allow_partial_alignment"] = "true"
        with path.open("rb") as audio:
            _, raw, _ = self.request(
                "POST",
                "/v1/asr/tasks",
                files={"file": (path.name, audio)},
                data=fields,
            )
        return json.loads(raw)

    def cancel(self, task_id):
        if task_id in (".", "..") or not task_id.strip():
            raise ValueError("无效任务 ID")
        payload = json.loads(
            self.request(
                "POST", "/v1/asr/tasks/" + quote(task_id, safe="") + "/cancel"
            )[1]
        )
        if (
            not isinstance(payload, dict)
            or payload.get("task_id") != task_id
            or payload.get("status")
            not in (
                "cancelled",
                "cancelling",
                "completed",
                "failed",
            )
        ):
            raise core.AsrProtocolError("取消响应无效，请查询任务状态")
        return payload["status"]
