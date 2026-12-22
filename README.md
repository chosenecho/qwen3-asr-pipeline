# qwen3-asr-pipeline

## 独立 CLI（M4）

使用 uv 管理 Python 3.12+ 和依赖，将 FFmpeg、FFprobe 加入 PATH。在仓库根目录运行以下命令。已有全局安装时，最后一行会刷新工具环境。

```powershell
uv sync --locked --dev
uv run --locked asr --help
uv tool install --force --editable .
```

默认使用内置 AMD 算力机。需要本机已配置 `pc` 和 SSH 别名 `pc-gpu`，算力机上已部署 [M5 服务](../qwen3-asr-server/docs/M5.md)。有待处理文件或运行 `asr health` 时自动复用或启动服务，读取密钥并建立私有隧道。预览、查询本地状态和全部跳过时无需联网。

```powershell
asr "D:\视频资料" --dry-run
asr health
asr "D:\视频资料"
asr status
# 如需取消，使用 status 显示的远程任务 ID，并指定提交时的端点
asr cancel TASK_ID --endpoint amd
asr "D:\访谈.wav" -o "D:\访谈结果" --endpoint studio
```

退出时关闭本次隧道。仅当服务由本次启动、队列和连接检查通过且没有其他使用者时才停止服务。启动失败或超时也执行同样的检查。无法确认时保留作业并显示 ID，可用 `pc jobs` 核实。取消命令只连接运行中的服务。

默认端点为 `amd`，可用 `ASR_ENDPOINT` 更改。显式设置 `ASR_AMD_BASE_URL` 时使用手动模式，按需设置 `ASR_AMD_API_KEY`。命名端点如 `studio` 读取 `ASR_STUDIO_BASE_URL` 和 `ASR_STUDIO_API_KEY`。手动地址、其他命名端点和 `--url` 均无需 pc 或 SSH。

每个输入在旁边创建独立的 `<名称>_transcripts` 目录。TXT、SRT 和含逐词时间戳的完整 JSON 按原目录并排保存。`.asr` 保存任务库和缓存，不要删除或混用。相同命令可继续任务，完整结果自动跳过。`asr status -o 输出目录` 可查询指定库，不带路径时读取最近一次运行的输出库。

每次处理一个远程任务，同时最多在本地准备下一个文件。支持的音频在限额内直接上传。视频取第一条音轨，优先原样封装，例如 AAC 用 M4A，Opus 用 MKA。无法直接封装或文件过大时，转成 16 kHz 单声道 FLAC。上传文件上限为 500 MiB，时长上限为 8 小时。转换后仍超限的文件会报告失败。

三种结果校验通过后清理远程任务和生成的音频，`--keep-audio` 可保留本地缓存。原件始终保留。Ctrl+C 中断本地运行，远程任务继续。显式取消返回 `cancelling` 表示服务仍在处理取消请求。失败和取消时保留缓存。

重复原命令优先恢复已知任务 ID。提交结果未知时请先核实服务端，避免重复提交。使用 `--overwrite` 前检查输出目录，它允许替换已有文件，不能覆盖处理中或结果未知的请求。

### 进度和恢复

终端显示批次和当前文件两条进度。批次只统计本次需要处理的文件，完成首个文件后按平均耗时估算剩余时间。文件进度来自服务端完成的片段比例，倍速和剩余时间为估算值。片段时长不一，短文件可能在首次更新前就完成。重定向到日志时逐行输出。恢复旧任务的批次省略平均倍速。

| 运行情况 | 处理方式 |
|---|---|
| 连接中断、轮询超时或服务暂不可用 | 自动等待重试，默认依次等待 1、2、4、8、16 秒。内置 AMD 模式会自动重建失效的 SSH 隧道。仍未恢复时暂停，服务恢复后重复原命令。 |
| 已知任务 ID | 优先查询原任务。服务重启后可能重新处理该文件，进度可以回退。用 `asr status` 查看本地最后记录的进度和 ID。 |
| 提交待核实 | 服务可能已接收文件。先核对端点和服务记录，CLI 不会自动重传，`--overwrite` 也不会跳过保护。 |
| 任务不存在或响应无效 | 保留原 ID，检查端点和服务记录。纠正后重复原命令。 |
| 磁盘写入失败 | 腾出空间后重复原命令。优先校验已写文件，必要时从原任务重新获取结果。 |
| 单文件准备或识别失败 | 其他文件继续，最后汇总失败原因。处理原因后重跑即可。 |

## Legacy Python v2

The following commands apply only to existing v2 libraries. They have separate storage and defaults. Do not point v2 commands at the new CLI's state database.

## Start a new library

Copy `.env.example` to `.env` and configure a local server or Modal endpoint. Existing environment variables win. The following PowerShell example assumes a running local ASR server.

```powershell
Copy-Item .env.example .env
python asr_pipeline.py endpoints --endpoint local --check
python asr_pipeline.py extract "D:\Videos" --group course1 --workers 4
python asr_pipeline.py transcribe --group course1 --endpoint local --concurrency 4 --save-json
python asr_pipeline.py status --group course1
python asr_pipeline.py list --group course1 --asr-status failed --json
```

The first extract initializes `data/pipeline-v2.db`. Use `--db PATH` **before** the command for a separate library. Audio goes to `data/audio-v2`, transcripts to `data/transcripts-v2`. Keep each library's roots separate. Use the same group and directory root for subsequent scans. A single file is relative to its parent directory.

| Command | Behavior in v2 |
| --- | --- |
| extract | Scan supported videos recursively, register the batch, then extract MP3, Opus, WAV or M4A (`--preset copy` with AAC fallback). Repeating a scan skips matching source and audio stamps. |
| transcribe | Select by group or comma-separated `--ids`. Use `--limit`, `--language`, `--include-words`, `--save-json`, `--no-retry-failed` or `--keep-remote-task` as needed. |
| endpoints | Show named endpoint URLs and word settings. `--check` performs authenticated GET /health. Use `ASR_<NAME>_BASE_URL`, `_API_KEY`, `_HEADERS` (JSON object) and `_INCLUDE_WORDS`. Explicit URL overrides do not inherit unrelated credentials. |
| status / list | Return grouped counts and errors or individual rows. `--json` selects compact JSON. Inspect paths and task IDs locally before sharing output. |
| reconcile | Preview repairs. Add `--apply` to invalidate stale audio or transcripts and finish interrupted writes whose checksums match. Pass the original `--output-dir` if customized. |
| reset | Reset the selected stage and statuses in SQLite. Files remain on disk. Resetting audio also invalidates ASR. |

## Routing and recovery

For the single-worker AMD server, use `--mode async --concurrency 1 --prefetch 0` even for short files. Leave `--language` unset. Add `--save-json --include-words` for word timestamps. Once polling exhausts its connection retries, the CLI pauses new submissions and retains the remote task ID. Restore the connection and repeat the same command. A refused connection before upload can be retried. A lost submission response still requires verification.

- Auto mode uses synchronous transcription for Modal URLs or Modal authentication headers. For other endpoints, recordings longer than 150 seconds use asynchronous tasks by default. A 503 with `ASYNC_TASKS_DISABLED` during submission falls back to synchronous transcription, including when prefetch is on.
- `--prefetch N` permits up to N extra workers to prepare or submit requests beyond the active polling/sync limit. `--watch` follows the current extraction batch and rechecks after draining. Start it after registration. Extraction marks the selected batch pending before workers start, including overwrites. Skipped matching files do not count toward the extraction limit. Watch rechecks changed audio versions and skips failed extractions. A hard crash can leave unfinished audio waiting. Resume extraction or interrupt watch with Ctrl+C.
- If changed inputs would invalidate an active or uncertain request, `reconcile` reports a conflict and returns 2. `--apply` preserves the request and repairs other safe rows. Verify the remote outcome before resetting or overwriting.
- To resume a paused task, repeat the original transcribe command with the same endpoint and options. A saved task ID is polled directly. A local timeout or missing remote task keeps that identity. An unknown submission outcome requires manual verification at the server before using `--overwrite` or resetting. Either can duplicate work.
- Each stage allows one Python writer per database. OS locks release on process exit. Empty `.lock` files beside the database can remain. Use one database per output tree. Pi and other databases do not participate in these locks.
- Output files are `<stem>.txt`, `<stem>.srt` and optionally `<stem>.json` under the group and relative folder. Async subtitles come from returned segments. Each file is replaced atomically. A crash can leave a mixed set. The database stores SHA-256 digests before replacement and validates them before recovering. No completion marker is created.
- A complete, untracked set such as Pi output is left untouched without claiming its provenance. Partial untracked sets require review before explicit overwrite. Keep the original output root for tracked rows. To get missing raw JSON after a successful text-only run, use `--save-json --overwrite`. Once a row tracks JSON, overwrites refresh it alongside TXT and SRT even when you omit `--save-json`.
- SQLite uses WAL with synchronous NORMAL. Process interruptions are recoverable. Power failure can roll back recent commits. Source and audio stamps use file size and modification time. Use explicit overwrite after replacing content while preserving both.

```powershell
python asr_pipeline.py reconcile --group course1
python asr_pipeline.py reconcile --group course1 --apply
python asr_pipeline.py reset --group course1 --stage asr --status failed
```

## Breaking changes

Start with a fresh database. There is no legacy upgrade, adoption, old task resumption or run history table. Unknown schemas are rejected. The old `data/pipeline.db`, `data/audio` and `data/transcripts` are not default targets. CLI output, state fields, configuration parsing and status codes changed. The old progress frequency and legacy adoption flags are removed. Batch failure or interruption returns 2. Configuration errors return nonzero.

The unchanged Release tool still reads `data/pipeline.db` and `data/transcripts`. Running it may package **old** content. It will not discover the v2 library. Its public snapshots are not executable v2 databases. Do not rename a v2 database to replace a legacy library. Preserve the old library separately.

## Verification

Hypothesis is a development dependency only.

```powershell
uv sync --locked --dev
uv run --locked python -X utf8 -m unittest discover -s tests -v
uv run --locked python benchmarks/history.py
```

See the [current development plan](DEVELOPMENT_PLAN.md) for upcoming work. The [archived v2 plan](docs/DEVELOPMENT_PLAN_v2.md), [defect register](docs/defects.md) and [performance report](docs/results.md) document the v2 workloads, evidence and limitations.
