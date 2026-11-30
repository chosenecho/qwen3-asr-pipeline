# qwen3-asr-pipeline

面向 [Qwen3-ASR](https://github.com/QwenLM/Qwen3-ASR) HTTP 服务的批量视频转写工具链：提取音轨、并发调用 ASR 生成 `.txt` / `.srt`（可选词级 `.json`），并用 SQLite 记录每条任务的实时进度。附带 Pi Coding Agent 扩展和 GitHub Releases 产物分卷打包脚本。

## 为什么用这套脚本

- **零 Python 第三方依赖**：`asr_pipeline.py` 和 `scripts/release_artifacts.py` 只用 Python 3.10+ 标准库和 `ffmpeg` / `ffprobe`，通过 uv 统一管理 Windows 和 Linux 上的运行环境。
- **SQLite WAL 断点续跑**：任务 ID、请求指纹与执行阶段持久化；轮询临时失败后重跑继续原任务。提交响应丢失时标记为“结果未知”，待核实后显式重建，避免自动重复上传。
- **结果有效性检查**：输入与参数指纹检测过期状态，转写产物以摘要和完成标记确认整套写入；多点文件名保留完整，同名目标在发起请求前报告冲突。
- **边提边转 + 预上传**：`extract` 和 `transcribe --watch` 可同时跑；`--prefetch` 会在当前推理结束前预先提交下一条异步任务，减少网络等待空窗。
- **多端点与 Modal 双层鉴权**：同一份 `.env` 管理本地服务与 Modal 端点（`Modal-Key` / `Modal-Secret` + `Authorization: Bearer`），命令行加 `--endpoint modal` 即可切换。

## 环境要求与快速开始

依赖：[uv](https://docs.astral.sh/uv/getting-started/installation/)、`ffmpeg` / `ffprobe`（需在 `PATH` 中）。项目兼容 **Python 3.10+**，默认使用 Python 3.12，uv 可自动安装所需解释器。按需可选：`gh` CLI（发布 GitHub Releases）、[Pi Coding Agent](https://github.com/badlogic/pi-mono)（使用 `.pi/extensions/qwen-asr.ts`）。

```bash
git clone https://github.com/chosenecho/qwen3-asr-pipeline.git
cd qwen3-asr-pipeline
uv sync --locked
cp .env.example .env
# 编辑 .env，填入 ASR_BASE_URL（或 ASR_MODAL_*）

# 1. 检查端点配置
uv run python asr_pipeline.py endpoints

# 2. 提取音频（默认 16kHz 单声道 48kbps MP3，写入 data/audio/<group>/）
uv run python asr_pipeline.py extract ./videos/my_channel --workers 8

# 3. 批量转写（输出 .txt + .srt 到 data/transcripts/<group>/）
uv run python asr_pipeline.py transcribe --group my_channel --concurrency 4

# 4. 查看进度
uv run python asr_pipeline.py status
```

`uv sync --locked` 按锁文件创建项目虚拟环境；后续 `uv run` 自动使用该环境，无需手动激活。Python 脚本仍只依赖标准库，可在已有 Python 3.10+ 环境中直接运行。`ffmpeg` / `ffprobe`、`gh` 和 Pi 需另行安装。

`status` 输出示例：

```text
SQLite DB: /path/to/qwen3-asr-pipeline/data/pipeline.db

Group: my_channel (total=105)
  Audio : done=105/105 (100.0%) | pending=0 running=0 failed=0
  ASR   : done=105/105 (100.0%) | in_progress=0 pending=0 failed=0 (avg_progress=100.0%)
  Volume: video=54.90 GB -> audio=3.10 GB | total_duration=154h17m23s
```

## 核心用法（`asr_pipeline.py`）

默认数据全部落在 `data/`（已被 `.gitignore` 忽略）：状态库 `data/pipeline.db`（WAL 模式）、音频 `data/audio/<group>/`、转写结果 `data/transcripts/<group>/`。

```bash
# 提取音频：--preset 支持 asr-mp3（默认）/ copy（无损 .m4a）/ opus / wav
uv run python asr_pipeline.py extract ./videos/my_channel --preset asr-mp3 --workers 8

# 走 Modal 端点转写，同时保存原始词级 JSON，并监听 extract 新产出的音频
uv run python asr_pipeline.py transcribe --endpoint modal --group my_channel --concurrency 4 --save-json --watch

# 校验端点 /health 连通性（注意：对 Modal 端点执行会唤醒远端容器）
uv run python asr_pipeline.py endpoints --endpoint modal --check

# 查看指定状态条目，或重置失败/卡住的任务
uv run python asr_pipeline.py list --group my_channel --asr-status failed --limit 20
uv run python asr_pipeline.py reset --stage asr --status failed,running --group my_channel
```

转写路由规则：`--mode auto`（默认）将时长 `<= 150s`（或无法探测时长且体积 `<= 3 MiB`）的音频发往同步接口 `POST /v1/asr/transcribe`，更长音频发往异步接口 `POST /v1/asr/tasks`，完成后自动 `DELETE` 远端任务（传 `--keep-remote-task` 可保留）。完整参数见 `uv run python asr_pipeline.py <子命令> --help`。

### 状态核对、迁移与失败恢复

```bash
# 只核对本地状态和文件，不发网络请求
uv run python asr_pipeline.py reconcile --group my_channel

# 应用缺失/过期产物的状态修复
uv run python asr_pipeline.py reconcile --group my_channel --apply

# 自定义转写输出目录时，也用该目录查找尚未记入数据库的完成标记
uv run python asr_pipeline.py reconcile --output-dir ./outputs --apply

# 轮询临时失败可直接重跑，仍使用原 task ID
uv run python asr_pipeline.py transcribe --group my_channel --poll-retries 3
```

首次打开旧数据库会先在同级 `.migration-backups/` 生成私有备份，再迁移到 schema v1。新字段记录视频、音频与请求指纹及 ASR 阶段；指纹使用大小、修改时间和处理参数，不扫描整个视频内容。内容变化但大小和修改时间都保持的情况，需要显式重建。

重新扫描发现视频变化或切换提取 preset 时，下游状态失效。转写参数改变会使已完成的新格式结果失效；仍在运行的任务则保留原身份，替换前使用显式 `--overwrite`。轮询暂时超时、429/5xx、等待时间耗尽及本地写入失败都会保留已知任务，重跑继续取结果。上传响应丢失或提交过程中退出会进入 `submission_unknown`，先核实远端，再用 `reset` 或 `--overwrite` 重建；这两种显式操作可能产生重复远端计算。没有服务端幂等键时，不承诺严格一次执行。

每条转写增加隐藏的 `.<stem>.complete.json`，记录产物摘要；标记最后写入，数据库完成后才清理远端任务。`lecture.part1.mp4` 对应 `lecture.part1.txt`；多个输入生成同一路径时，在请求前报告冲突，`reconcile` 也会报告冲突并保留这些条目的原状态。

完成标记有效但数据库未记入时，直接重跑 `transcribe` 会先核对当前请求指纹、输入路径、产物名称和摘要，再补记完成。该恢复覆盖 pending/failed/running/queued，普通、预上传和 watch 路径遵循相同规则；整条恢复不发 HTTP 请求（包括 DELETE），不增加尝试次数，保留已知 task ID，计入本次完成数及 `--limit`。`--no-retry-failed` 仍排除 failed 条目。补记数据库再次失败会保留文件并以非零状态退出，继续重跑即可；也可用本地、默认 dry-run 的 `reconcile --apply` 补记。

`--overwrite` 和清除请求身份的 `reset` 会启动新尝试；发请求前撤销旧完成标记，保留旧正文文件，避免失败重建被旧标记误认成成功。缺失请求身份、参数变化或摘要失配的文件不用于自动补记。已有完成结果未保存 JSON 时，新增 `--save-json` 会报告缺口，需显式 `--overwrite` 重建。

历史结果没有指纹和完成标记，CLI 会标注未验证并保留它们。可用 `reconcile --apply --adopt-legacy` 将当前视频/音频建立为基线；这不验证历史 ASR 参数。显式 `transcribe --overwrite` 可生成可校验的新结果。历史远端任务参数未记录时也需核实后显式重建。

同一数据库的同一阶段/组按单活动进程使用；允许一个 `extract` 与一个 `transcribe --watch` 配合。线程锁不承担多个转写进程的任务分配。

## 端点配置（`.env`）

`asr_pipeline.py` 和 Pi 扩展共用项目根目录的 `.env`（参考 [`.env.example`](.env.example)）：

| 变量 | 说明 |
| --- | --- |
| `ASR_ENDPOINT` | 默认端点名，未设时为 `local` |
| `ASR_BASE_URL` / `ASR_API_KEY` | `local` 端点地址与 Bearer Key |
| `ASR_MODAL_BASE_URL` / `ASR_MODAL_API_KEY` | `modal` 端点地址与应用层 Bearer Key |
| `ASR_MODAL_KEY` / `ASR_MODAL_SECRET` | Modal 网关鉴权头（`wk-...` / `ws-...`） |
| `ASR_MODAL_INCLUDE_WORDS` | 是否默认请求词级时间戳（`true` / `false`） |

支持自定义任意命名端点：按 `ASR_<NAME>_BASE_URL`、`ASR_<NAME>_API_KEY`、`ASR_<NAME>_HEADERS`、`ASR_<NAME>_INCLUDE_WORDS` 配置后，用 `--endpoint <name>` 调用；也可用 `--url` / `--api-key` / `--modal-key` / `--modal-secret` / `--header "K: V"` 在命令行临时覆盖。

## Pi 扩展（`.pi/extensions/qwen-asr.ts`）

给 Pi Coding Agent 用的单文件扩展，不依赖 SQLite，适合对任意本地文件或目录直接跑转写（默认并发 3，结果默认输出在音频同目录）。只有输入/请求指纹和全部产物摘要匹配完成标记时才自动跳过；旧产物或标记失配会提示用 `--overwrite` 重建。异步任务在本地提交成功后默认删除，`--keep-remote-task` 可保留；Pi 的异步任务暂不支持跨进程持久化恢复。

取消发生在推理、字幕下载或本地提交前时，Pi 停止领取后续文件，当前条目标记为中断并保留已知 task ID；该任务保留在远端。提交一旦开始，会完成文件替换与标记协议，成功仍记为 done，真实写入错误则保留未完成状态。普通字幕请求失败仍使用本地 SRT 回退。Python 与 Pi 都拒绝响应中的失败状态、`success: false` 和已选文本字段的非字符串值，保留显式静音与纯文本五秒字幕回退。

- **当前目录启用**：在仓库根目录运行 `pi` 自动加载。
- **全局启用**：软链或复制到 `~/.pi/agent/extensions/qwen-asr.ts`。

支持两种调用方式：

```text
# 1. 斜杠命令（不消耗 LLM token）
/asr ./data/audio/my_channel --endpoint modal --out ./outputs --concurrency 4 --json

# 2. 自然语言（触发 asr_batch 工具）
把 ./data/audio/my_channel 下的音频批量转成 txt 和 srt，输出到 ./data/transcripts/my_channel，并发 4。
```

`/asr` 参数：`--endpoint`、`--out`、`--url`、`--api-key`、`--modal-key`、`--modal-secret`、`--header`、`--include-words` / `--no-include-words`、`--mode auto|sync|async`、`--concurrency`、`--lang`、`--json`、`--overwrite`、`--keep-remote-task`、`--no-recursive`。未配置 `.env` 时回退地址为 `http://127.0.0.1:8000`。

## 产物发布与恢复（`scripts/release_artifacts.py`）

源码仓库不提交大体积数据，转写文本与数据库快照通过 [GitHub Releases](https://github.com/chosenecho/qwen3-asr-pipeline/releases) 分发（原始音频留在本地）：

- `<group>-text.tar.gz`：`.txt` 和 `.srt`
- `<group>-json.tar.gz`：词级 `.json`（原始体积超过 450 MB 时自动按 `--max-part-raw-mb` 拆成独立的 `<group>-json-partXX.tar.gz`）
- `pipeline-db.tar.gz`：经 SQLite `backup` + `VACUUM` 导出的快照；默认 `--db-profile public` 按字段白名单导出，路径相对化，清除任务 ID、URL、错误消息和运行配置。它是归档索引，仅供 `status` / `list` 查询。`--db-profile private` 保存完整执行状态用于私有备份；旧 `--no-sanitize-db` 为 private 的兼容别名，与显式 public 冲突
- `MANIFEST.json`、`SHA256SUMS.txt`：文件清单与 SHA-256 校验和

```bash
# 本地打包到 release_dist/
uv run python scripts/release_artifacts.py package

# 打包并顺序上传到 GitHub Release（按 SHA-256 断点续传与重试）
uv run python scripts/release_artifacts.py publish --tag v2026.11 --title "Transcripts Release v2026.11"

# 从 Release 下载压缩包与 SHA256SUMS.txt 到 release_dist/ 后校验并恢复到 data/
uv run python scripts/release_artifacts.py restore release_dist
```

恢复入口先检查运行环境和路径冲突，再回滚目标目录的旧未完成事务；新下载目录缺少清单、分卷或存在坏摘要时，旧事务仍会先恢复。新源位于目标 `.release-restore/` 工作目录内会提前报冲突，以保留该源；旧回滚失败则保留日志并停止。没有旧事务时，坏新源会保持现有目标原样，也不会创建尚不存在的目标目录。

新批次默认要求 `MANIFEST.json` 和 `SHA256SUMS.txt`，校验清单及全部声明资产后才暂存解包并替换目标；缺少任一分卷会在新批次覆盖前终止，额外旧归档会忽略。`--skip-verify` 只跳摘要，仍检查清单、文件集合、大小与路径。恢复需要带 `tarfile.data_filter` 的 Python（3.12+ 或发行版补丁 3.10.12+），并保留显式路径检查与 `filter="data"`。

执行 `package` / `publish` 前暂停源转写目录的写入进程，确保打包期间文件集合与内容稳定；完成标记不参与归档，历史未带标记的文本仍按原规则打包。

打包成功后保留上一批到输出目录的 `.previous` 兄弟目录。恢复使用 `.release-restore/` 日志与备份，中断后下次恢复会先回滚未完成操作。多文件替换没有全局原子性，恢复期间应暂停目标目录的读写进程；数据库存在 WAL/SHM/journal sidecar 时会停止。私有快照中的绝对路径仍依赖原机器，跨 Windows/Linux 使用需要路径映射。公共快照的正文、标题和相对文件名保留原内容，字段脱敏不代表内容匿名化。

新 GitHub Release 先创建草稿，资产验证完成后再发布；已有公开 Release 更新时清单最后上传，短暂不一致应校验失败后重新下载。常规本地验证不会调用发布操作。

## uv 环境维护与服务器部署

`pyproject.toml` 声明 Python 兼容范围和依赖，`uv.lock` 记录解析结果，`.python-version` 指定默认 Python 3.12。当前使用 `package = false` 的脚本项目模式，`uv sync` 创建 `.venv/`，不构建或安装本项目为 Python 分发包。

拉取更新后，在仓库根目录运行 `uv sync --locked`；锁文件与项目声明不一致时应先核对变更，再执行 `uv lock` 更新并一并提交。`.venv/` 是本机生成的环境，跨机器部署时重新创建。

在 Linux 服务器部署时，将源码连同上述三个配置文件一起传入，安装 uv 与 `ffmpeg` / `ffprobe`，配置 `.env` 并设置权限：

```bash
cd /path/to/qwen3-asr-pipeline
chmod 600 .env
uv sync --locked
uv run --locked python asr_pipeline.py endpoints
uv run --locked python asr_pipeline.py status
```

服务器不能直连 GitHub 时，可传输 `git bundle` 并设置 `git config core.fileMode false`。如果服务器已安装兼容的系统 Python，可用 `uv sync --locked --offline --python /usr/bin/python3` 创建环境，后续运行也显式使用 `uv run --locked --offline --python /usr/bin/python3 python asr_pipeline.py status`。该离线路径适用于当前零第三方依赖的项目；uv 和兼容的解释器需提前安装。

Ubuntu 22.04 如需验证发行版补丁 Python 3.10.12，应显式选择 `/usr/bin/python3`；仅写 `--python 3.10` 可能选择 uv 管理的其他补丁版本。归档恢复还要求该解释器具备 `tarfile.data_filter`，见前文恢复说明。使用默认 Python 3.12 的运行命令前，执行 `uv sync --locked` 切回默认环境。

## 项目状态与开发

- **维护状态**：个人自用工具，随实际转写与部署需求维护。API 契约绑定 Qwen3-ASR HTTP 服务（`/health`、`/v1/asr/transcribe`、`/v1/asr/tasks`）。
- **代码约定与 Agent 指南**：见 [`AGENTS.md`](AGENTS.md)。
- **许可证**：仓库尚未添加 `LICENSE` 文件。

使用 uv 管理项目环境与 Python 依赖：`uv add <包名>` 添加运行依赖，`uv add --dev <包名>` 添加开发依赖，`uv lock` 更新锁文件。依赖变更时一并提交 `pyproject.toml` 与 `uv.lock`；当前两个 Python 脚本保持标准库实现，运行与测试依赖列表均为空。`.python-version` 指定默认 Python 3.12；验证其他兼容版本时可用 `uv run --python 3.10 python -m unittest discover -s tests -v`。

本地回归测试使用临时数据库和模拟网络：

```bash
uv run python -m unittest discover -s tests -v
uv run python -m py_compile asr_pipeline.py scripts/release_artifacts.py
node --test tests/test_pi_contract.mjs
```

Pi 离线测试使用 Node.js 24 内置 TypeScript 类型擦除与测试器，不新增 npm 依赖；它验证运行行为，完整 `tsc` 类型检查仍需 Pi 的开发依赖环境。Python 与 Pi 共用 `tests/fixtures/asr_cases.json`，统一结果包装、时间段与词级结果解析；纯文本字幕回退为 5 秒，不再次发起推理请求。
