# qwen3-asr-pipeline

**2026-12-27 正式结项，进入维护阶段。** 当前维护 Pipeline 0.2.0 与 M5 5.2 的已验收链路。见[完成范围](DEVELOPMENT_PLAN.md)、[局限与重启开发条件](PRD.md#maintenance)及[联合验收](docs/TRANSCRIPT_CONTRACT.md#s5-p6-review)。

## 独立 CLI（0.2.0）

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

每个输入在旁边创建独立的 `<名称>_transcripts` 目录。TXT、SRT 和 JSON 按原目录并排保存。JSON 保留全文、可验证的逐词时间及缺口说明。`.asr` 保存任务库和缓存，不要删除或混用。相同命令可继续任务，完整结果自动跳过。`asr status -o 输出目录` 可查询指定库，不带路径时读取最近一次运行的输出库。

每次处理一个远程任务，同时最多在本地准备下一个文件。单音轨音频在限额内直接上传。视频和多音轨音频显式取第一条音轨，优先原样封装。普通时间轴无法直接封装或文件过大时，转成 16 kHz 单声道 FLAC。分段映射必须通过单轨 M4A 复制校验，不能转码绕过。上传文件上限为 500 MiB，时长上限为 8 小时。转换后仍超限的文件会报告失败。

首次准备会流式读取原件计算 SHA-256，并记录选轨、上传文件身份和时间映射。对至少 256 MiB 的文件，摘要计算期间约每 2 秒向标准错误输出一次已读字节数和比例，短于 2 秒时可能没有进度行。含独立时间戳的容器还会检查音频帧。

**分段映射默认启用。** 支持[直传 M4A 的单次正向间隙](docs/TRANSCRIPT_CONTRACT.md#single-gap)和[限定的单音轨 MP4](docs/TRANSCRIPT_CONTRACT.md#piecewise-pts)。后者核实 AAC LC 双声道 48 kHz、零起点、已验证的跳变模式、原样复制和任务时钟后，按区间换算原媒体时间。普通同轴和固定偏移路径保持不变。未知跳变、漂移或证据不全时暂停该文件，不补静音。TXT 和 SRT 从同一份 JSON 派生。

**局部降级默认按能力协商。** 新任务遇到明确声明支持的 M5 5.2，CLI 自动申请局部降级，无需额外参数。旧服务或缺少能力声明时保持严格请求。完整对齐和静音都交付 [Transcript 1.0.0](docs/TRANSCRIPT_CONTRACT.md)。只有已协商且实际发生缺口时才交付 2.0.0。已提交任务沿用原请求和映射，升级不会重新识别已有结果。

完整重跑按文件属性和输出摘要快速跳过。使用 `asr "D:\视频资料" --verify-source` 可完整读取并核对已登记原件。旧任务没有可信摘要或发现内容不符时保留原记录并提示核实。这个选项仍会处理新增文件。只读预览请用 `--dry-run`。首次写入 v2、v3 或 v4 任务库前，在同目录创建并验证带版本号的数据库备份，再事务升级到 v5。任务库版本和转录 JSON 版本相互独立。预览和查询不会升级。升级数据库不会自动转换已有三件套。

**如何阅读部分对齐结果**　按 [M5 5.2 协议](../qwen3-asr-server/docs/TRANSCRIPT_CONTRACT_PLAN.md#partial-wire)确认的任务若只有个别切片主对齐越过片尾，JSON 使用 [Transcript 2.0.0](docs/TRANSCRIPT_CONTRACT.md#partial-alignment)。TXT 保留全文。JSON 中缺口段保留正文范围、切片号和原因，两个时间均为 `null`。SRT 只包含有时间的段，连续编号，缺口之后的字幕仍在原来的播放位置。CLI 和 `asr status` 会显示降级片数与跳过的字幕条数。部分对齐也属于已交付，单独出现时退出码为 0，重复运行不会重识别。旧读者必须先检查 `schema_version`。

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

### 本地恢复与历史迁移

```powershell
asr "D:\视频资料" --offline
asr cleanup -o "D:\视频资料_transcripts" --endpoint amd
asr migrate "D:\旧库\.asr\state.db" -o "D:\迁移预演" --dry-run
asr migrate "D:\旧库\.asr\state.db" -o "D:\迁移预演" --archive-dir "D:\旧库" --evidence "D:\证据.json"
```

使用自定义输出目录时，恢复也要带原来的 `-o`。本地恢复优先使用已登记的写入组、可信 JSON 和原始响应。`--offline` 允许写入本地库和修复文件，全程不联网。仅 TXT 或 SRT 损坏时无需重新提取音频。无法核实 JSON 和原始响应时，正常模式只查询同一端点的原任务，找不到时保留记录。确认需要新转录后才使用 `--overwrite`。

本地库默认保留已登记的原始响应正文供修复，覆盖或异常中断后可能留有多个版本。请保护整个 `.asr` 目录，不要随三件套公开。三件套逐个替换完成后才提交整组摘要和远端清理记录。外部直接读取可能遇到替换中的混版，程序读取时使用 `asr_delivery.read_published` 校验。远端删除失败不影响已交付结果，下一次连接同一服务处理任务时自动补偿，或用 `cleanup` 单独重试。完整跳过和纯本地修复不会为清理而联网。

`migrate` 只读旧库，按旧摘要校验完整 M5 三件套，在独立目录转换。旧库处于 writing 且三件套不完整时，先在原库恢复。文件已搬迁时，`--archive-dir` 指定保留原相对路径的三件套根目录。原媒体仍须可读。缺少证据时输出待核实原因，退出码为 2。重复导入同一份归档沿用原文档 ID。回退时继续使用保留的旧库和旧文件，升级前的数据库备份本身不含三件套。

可选 `--evidence` 接受 JSON 对象，以旧库登记的 JSON 文件 SHA-256 为键。每个值可补入经独立核实的 `source_sha256`、`source_duration_ms`、`audio_stream_index`、`time_mapping`，不能覆盖冲突记录。时间映射沿用 [媒体核验](asr_media.py) 记录的容器、音轨、时钟方法、秒偏移和连续帧证据。旧版单音轨 WebM 转 MP3 可使用 `mode=archive_mp3`，另提供 `upload_sha256` 和至少三个 `anchors`，每项依次为 16 kHz PCM 采样位置、相对滞后样本数和相似度。迁移会核对输入证据，不会自行推算历史选轨或重做锚点比对。

### 在 Python 中转换并校验

转换器按[转录契约](docs/TRANSCRIPT_CONTRACT.md)区分 [v1 Schema](schemas/transcript.v1.schema.json) 和 [v2 Schema](schemas/transcript.v2.schema.json)。下列调用不会联网或写文件。

```python
from asr_transcript import convert, render, validate

notes = []
doc = convert(raw_bytes, media_row, transcript_id=registered_id, diagnostics=notes)
validate(doc)
txt_bytes, srt_bytes = render(doc)
```

`media_row` 应为同一请求已核实的 P1 媒体记录。转换器核对已登记的任务 ID，已清理 ID 的归档则核对原 JSON 字节摘要。调用方负责核实端点和请求归属，保留原响应、诊断和独立的文档 ID。缺少媒体摘要、音轨、时钟或唯一归属时，保留原件，补齐证据后再试。修正跨标点边界时，`notes` 会记录修正前后的字幕范围。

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

## Modal 异步端点和单文件接收

服务端使用 `deploy.modal_jobs` 时，设置 `ASR_MODAL_BASE_URL`、`ASR_MODAL_API_KEY`、`ASR_MODAL_KEY` 和 `ASR_MODAL_SECRET` 后运行 `asr 文件 -o 输出目录 --endpoint modal`。CLI 仅在服务声明 `chunk_upload_v1` 时分块传输，校验整件摘要和回执标识。新端点显式声明 5.2 局部对齐能力时，分块协议也会申请并核对服务端回显，其余端点保持严格对齐。先升级客户端再部署新服务端。

为每个输入指定独立输出目录。命令成功后，调用 `asr_delivery.read_single(output, source)` 取得文件名到原始字节的映射。接口检查输入版本、唯一归属及已提交的整组文件，失败时不得从目录猜测成品。私有任务库不属于交付物。
