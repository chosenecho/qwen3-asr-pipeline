# 可靠性修复方案（第二轮）

状态：已实施，验证记录见第 8 节。编写与实施日期：2026-11-30；评估基线：`b3a1ec8`。本方案承接 [第一轮修改方案](design-change-plan.md)，第一轮已落地行为继续有效。第 2–7 节保留修复前证据和实施要求，其中问题定位的行号对应评估基线。

## 1. 目标与交付范围

本轮目标是修正四个已复现的行为：失败响应被接纳为成功结果、同步产物已提交后重跑重复推理、旧恢复事务受新归档校验阻塞，以及 Pi 字幕下载阶段吞掉取消。随后集中状态转换与候选判定，降低后续修改的维护成本。

保持 Python 3.10+ 标准库、Windows/Linux、两个 Python 单文件入口、Pi 独立单文件和现有 CLI 参数。沿用 schema v1 与完成标记 v1，本轮预计无需数据库迁移或新运行依赖。

实施分成两批：

1. **正确性修复**：扩充正式回归测试，逐项修复四个问题，同步运行说明。这一批可独立交付。
2. **内部整理**：在第一批测试通过后收拢状态操作与候选判定，保持用户可观察行为。独立提交差异，便于评审与回退。

本文最初按“写一个修复方案”编写，随后按“开始修复”实施。实际落地内容与验证边界记录于第 8 节。

## 2. 修复项 A：统一 Python/Pi 的失败响应契约

### 问题与位置

- Python 的 `_extract_segments_and_text()` 逐层解包时未排除失败状态，`AsrClient.sync()` 会接纳带文本的失败响应。见 [结果解析](../asr_pipeline.py#L1515) 与 [同步入口](../asr_pipeline.py#L1618)。
- Pi 的 `normalizeSegment()` 将任意文本值交给 `String()`，使数值等非字符串进入字幕。见 [分段解析](../.pi/extensions/qwen-asr.ts#L264)。

### 修改方案

先扩充 [共享样例](../tests/fixtures/asr_cases.json)，沿用现有 `error: true` 结构，让两套测试读取相同预期；再修改解析器：

1. 对实际遍历的每一层 `result/data/output` 包装，先判定失败，再读取下层内容。`status/state` 命中现有失败状态集合，或 `success` 严格等于布尔值 `false`，均报协议错误。外层成功不覆盖内层失败，外层失败也不被内层文本覆盖。
2. 分段及词级的已选文本字段须为字符串。数值、布尔值、数组、对象和显式 `null` 均作为协议错误；缺失字段的既有空串行为保留。字段别名继续按各入口既有支持处理，本轮只统一共有字段的类型规则。
3. 继续支持无状态但结构有效的文本/分段，以及显式静音：`{"text":""}` 和 `{"status":"completed","segments":[]}`。
4. 纯文本 SRT 仍使用本地 5 秒回退，协议校验失败后不再发起另一种推理请求。

### 正式回归

在共享夹具中增加：

- `failed/error/cancelled` 加有效文本；`success: false` 加文本。
- 外层成功、内层失败；外层失败、内层成功；多层 wrapper 中间失败。
- segment/word 文本分别为数值、布尔值、数组、对象、`null`。
- 缺失文本字段、空字符串、无状态有效文本和显式静音的兼容用例。

另在 Python 同步入口测试 HTTP 200 的失败 JSON：退出非零、DB 非 done、没有新完成标记、仅一次 POST。已有历史产物不得因这次失败响应被覆盖。Pi 以同样的入口级断言验证不提交失败结果。

**验收：** 两套解析器对新增共享样例得到相同的接纳/报错结论；有效样例文本与时间段保持一致。

## 3. 修复项 B：网络请求前恢复已提交的本地产物

### 问题与位置

[转写提交顺序](../asr_pipeline.py#L1903) 是完成产物提交后再写 DB。若 DB 记完成失败，同步结果会留下有效完成标记，但重跑只有 DB 已 done 的分支才校验它，因而重复 POST。

### 修改方案

提炼一个本地检查 Module，复用 `TranscriptStore`，由 `transcribe` 与 `reconcile` 调用。Interface 返回已验证的产物路径或未匹配原因；检查不发网络、不更新 DB、不修改产物。名称和具体数据结构可在实施时确定，无需建立通用恢复框架。

自动补记完成必须同时满足：

1. 属于当前命令选中的条目，音频存在且状态可处理，目标路径无冲突；public 快照仍禁止执行。
2. 当前音频/请求指纹已计算，DB 保存的非空 `asr_fingerprint` 与当前请求一致；不能用旧 marker 给无指纹记录建立新来源。
3. marker 的 producer、schema、输入指纹、请求指纹、产物文件名、大小、SHA-256 均有效；请求要求 JSON 时对应 JSON 也完整。
4. `--overwrite` 未启用。显式 overwrite 必须生成新尝试；reset 清空的请求身份必须保持失效，旧 marker 不得撤销 reset 的意图。
5. 已知活跃任务仍满足规范化端点及请求身份要求；本地恢复不得绕过现有身份校验。

候选处理顺序调整为：选择与冲突检查 → 输入/任务身份检查 → 按用户选项决定是否处理 → 本地产物检查 → 已有远端任务恢复或新推理。匹配的本地产物在未知提交拦截和新网络操作之前补记 done；无匹配证据的 `submission_unknown` 继续要求显式处理。

`--no-retry-failed` 继续排除 failed 条目；需要修复该类状态时可使用既有 `reconcile --apply`。历史无指纹/无 marker 结果保留当前处理方式。

自动本地恢复成功时：

- 使用已验证路径调用 DB 完成操作；不增加 `asr_attempts`，不创建新的远端任务。
- 日志明确标注“从本地产物恢复”；计入本次 done、total 与 limit，避免无声绕过批次数量限制。
- 本地恢复路径保持零 HTTP，包括 DELETE。已知 task ID 留作运维查询；本轮不增加持久清理队列。普通网络转写路径仍在 DB 完成后按配置清理。
- 补记 DB 再次失败时退出非零，保留文件与 marker，不回退为推理；下一次仍可进行本地恢复。

### 正式回归

扩充 [转写测试](../tests/test_transcribe.py) 与 [产物测试](../tests/test_outputs.py)：

- 同步响应成功 → marker 已写 → 注入 `mark_asr_done` 失败 → 普通重跑；两次运行累计仅 1 次推理 POST，第二次零 HTTP，最终 done，attempts 不变。
- 有效 marker 分别配合 pending/failed/running/queued 状态及匹配的已知请求身份，验证允许的本地恢复；覆盖普通与 prefetch 路径。
- 无指纹、显式 reset、请求/音频变化、摘要损坏、缺 JSON、输出冲突均不被误补记；未知提交且缺有效 marker 时零 POST。
- `--overwrite` 仍产生新尝试；`--no-retry-failed` 仍保持筛选行为；limit、计数与 public 快照约束不变。
- reconcile dry-run 零状态修改；apply 与 transcribe 对同一组有效产物得出一致结论。

**验收：** 已完整提交且身份匹配的结果，在数据库完成状态缺失时可直接重跑恢复，过程中零网络请求；失效或显式重建意图不被旧产物覆盖。

## 4. 修复项 C：先恢复旧事务，再校验新归档

### 问题与位置

[restore_artifacts()](../scripts/release_artifacts.py#L667) 当前先 `validate_release()`，后 `_recover_restore()`。旧事务中断后，新源不完整会阻止旧目标回滚。

### 修改方案

将入口拆成明确的顺序：

1. 检查运行环境能力，解析目标及源路径；保留目标路径、符号链接和数据库 sidecar 等已有保护。若新源位于将被清理的事务工作目录内，应在清理前报告路径冲突。
2. 目标存在时，先恢复其未完成事务。备份缺失、日志异常或活动 DB sidecar 导致恢复失败时保留日志并退出，不开始新批次。
3. 再完整验证新源的 MANIFEST、SHA 表及声明资产。
4. 校验成功后才为新批次创建目标/暂存目录，按既有协议解包与提交。

区分两个承诺：

- 没有旧事务时，新源无效应保持现有目标原样，且不创建新的恢复事务。
- 存在旧事务时，即使新源无效，也应先把目标恢复到旧操作前的版本，然后报告新源错误。这次目标修改属于旧事务回滚。

显式路径检查、`filter="data"`、完整资产集合验证和 `--skip-verify` 仅跳过摘要的语义继续保留。

### 正式回归

在 [发布恢复测试](../tests/test_release_artifacts.py) 通过公开 `restore_artifacts()` 入口验证组合行为：

- 构造 committing journal、旧备份和部分新目标，再分别提供缺 MANIFEST、缺 SHA、缺分卷、摘要错误的新源：旧内容恢复，新事务未启动。
- 新源无效且没有旧事务：目标字节不变；不存在的目标不被提前创建。
- 旧事务备份缺失或 DB sidecar 存在：先报恢复失败、保留日志，不验证/解包新批次。
- 旧事务恢复成功且新源有效：随后正常恢复新批次。
- 重复调用后旧回滚幂等；已有路径穿越、链接、重复目标和 `skip-verify` 测试全部保持通过。

**验收：** 旧事务恢复不依赖新归档完整性；新批次仍在全量校验成功后才写入目标。

## 5. 修复项 D：明确 Pi 取消与本地提交的分界

### 问题与位置

[字幕下载 fallback](../.pi/extensions/qwen-asr.ts#L502) 吞掉 AbortError，[runBatch](../.pi/extensions/qwen-asr.ts#L723) 在提交前未重新检查 signal。

### 修改方案

1. 字幕下载 catch 中，如 `signal.aborted` 或异常属于取消，则向上传播；普通网络/HTTP 字幕失败继续本地 SRT 回退。
2. 转写返回后、读取输入身份等异步操作完成后，在调用 `commitTranscript()` 前紧邻检查一次 signal，避免中间 await 留下取消窗口。
3. 本地提交一旦开始，提交协议持续执行至成功或真实 I/O 错误，不在逐文件 replace 之间插入取消检查。成功后报告已完成；I/O 失败保留既有 marker 失效与远端结果保留语义。
4. 沿用当前 outcome 结构和双 execute 参数适配，不为本轮新增 cancelled 枚举。提交前取消明确报本次中断，不能归为 done；中断后不再领取新任务。
5. 提交前取消不 DELETE 远端任务；输出可获得的 task ID，便于人工核对。Pi 的跨进程恢复仍为暂缓项，文档说明重跑可能创建新计算。

### 正式回归

扩充 [Pi 离线测试](../tests/test_pi_contract.mjs)：

- 调用前取消：零 HTTP、零新产物。
- 轮询中取消：不提交本地产物、不 DELETE。
- 字幕 fetch 或读取字幕 body 时取消：传播取消，不执行 fallback 后提交。
- 最后一次输入身份检查期间取消：在 commit 前拦截。
- 普通字幕下载失败：正常回退并提交成功。
- 提交开始后取消：要么形成完整可验证 marker 并报告完成，要么因真实写入失败保持 marker 无效；取消本身不截断提交。
- 覆盖 `--keep-remote-task` 与两个 execute 参数布局；用 runBatch/outcome 与文件断言验证，不仅测试底层返回值。

**验收：** 提交前的取消阻止新产物提交，提交中的取消保持产物提交协议完整，普通字幕回退保持可用。

## 6. 第二批：集中状态转换与调度判定

第一批通过后再进行，原则是减少调用者必须知道的状态与顺序，保留单文件交付。

### 状态操作

在 StateDB 中以明确业务动作集中更新：开始尝试、保存远端身份、保留可恢复失败、完成、下游失效。每个动作在 `self._lock` 下单事务完成。

- 开始异步尝试时一起保存请求指纹、端点、submitting、清空旧 ID、增加 attempts，消除开始动作与指纹写入分离。
- 已知 ID 与 polling 继续同事务持久化，保留对历史 submitting/submission_unknown + 已知 ID 的恢复兼容。
- `invalidate_audio()` 将音频与下游 ASR 失效合并为一个事务，避免调用两个各自提交的方法；避免普通 Lock 嵌套获取。
- 失败操作显式区分“保留可恢复身份”和“确认远端失败”，调度端不再组合多次 phase 更新表达一个动作。

### 候选判定

提炼输入快照到判定结果的小 Interface：跳过、本地恢复、远端恢复、新建、需显式处理。判定本身不提交 SQL、不发网络、不打印；文件验证与当前状态作为输入提供，调度层统一执行动作并维护计数。

保留整体目标冲突预检。删除未使用的 `get_items_for_transcription()`，或让它承担唯一清楚的选择职责，避免维护两套状态筛选规则。将 `ready.pop(0)` 改为 `deque.popleft()`。

本轮不要求拆解 AsrClient.poll 的 StateDB 依赖；它可在确有独立测试收益时另做小改动，避免扩大第一批修复面。

**验收：** 第一批新增测试及已有回归全部通过；提交/恢复次数、退出码、watch/prefetch 行为保持一致；不以圈复杂度下降代替行为验收。

## 7. 文件清单、验证与交付

### 计划修改的文件

- [asr_pipeline.py](../asr_pipeline.py)：失败契约、本地产物恢复、随后状态与调度整理。
- [Pi 扩展](../.pi/extensions/qwen-asr.ts)：文本类型校验、取消检查点与提示。
- [发布脚本](../scripts/release_artifacts.py)：恢复入口顺序。
- [共享夹具](../tests/fixtures/asr_cases.json)、[产物测试](../tests/test_outputs.py)、[转写测试](../tests/test_transcribe.py)、[状态测试](../tests/test_state.py)、[发布测试](../tests/test_release_artifacts.py)、[Pi 测试](../tests/test_pi_contract.mjs)：正式回归。
- [README](../README.md)：本地自动恢复、取消分界、旧事务回滚，以及 package/publish 前暂停源转写写入的运行前提。
- [AGENTS](../AGENTS.md)：在实施时同步新不变量；修改前按仓库文档技能要求读取对应指导。

打包仍兼容历史无 marker 结果。本轮补充暂停写入说明，不承诺在线一致快照。流式上传、多进程领取、Pi 持久化恢复、不可变 release 资产和模型版本标识继续单独规划。

### 实施顺序

1. 把本次探针转成正式失败回归，确认每条测试确实触发现有问题；忽略目录中的探针不作为最终验收依赖。
2. 依次修复共享契约、Python 本地恢复、release 恢复顺序、Pi 取消；每项先跑相关测试，再跑整套回归。
3. 更新 README 和维护不变量，完成第一批评审。
4. 另做状态/候选整理，复用同一套行为测试验收。

### 验证命令

以下命令已同步为当前 uv 工作流，在仓库根目录执行；第 8 节保留实施时的原始命令与验证结果。环境维护和服务器部署见 [README](../README.md#uv-环境维护与服务器部署)。

```bash
uv sync --locked
uv run python -m unittest discover -s tests -v
node --test tests/test_pi_contract.mjs
uv run python -m py_compile asr_pipeline.py scripts/release_artifacts.py
uv run python asr_pipeline.py endpoints
uv run python asr_pipeline.py --db <临时目录>/pipeline.db status
git diff --check
```

状态 smoke 使用本机实际临时路径；endpoints 不带 `--check`。自动测试只使用临时目录、临时 SQLite 和模拟 HTTP，不调用真实 ASR、Modal 或 GitHub 发布。

当前基线测试为 Windows Python 62 项、Pi 21 项通过；修复后按新增行为断言验收，不预先承诺固定测试总数。目标验证环境为 Windows/Python 3.12/Node 24 与 Ubuntu 22.04/发行版 Python 3.10.12；后者必须实际运行后才记录兼容通过。Node 类型擦除测试与完整 Pi tsc 检查分别记录。

### 完成标准与回退

四项修复均有公开入口级回归，且失败契约不会提交无效结果、本地恢复零网络、旧事务独立恢复、Pi 取消符合提交分界。旧库、历史产物、overwrite/reset、JSON 缺口和任务身份保护无回归。

本轮不迁移 schema 或 marker。回退时应按模块区分修复与整理的相关差异。已发生的恢复操作涉及真实文件回滚，回退代码不会撤销这些数据变化，操作日志和备份仍按原协议处理。

## 8. 实施与验证记录（2026-11-30）

四项修复及第二批整理已落地：

- **响应契约**：Python 在逐层解包时先排除失败状态和严格布尔 `false`；Pi 校验所选 segment/word 文本类型，显式 null 不回退别名。共享夹具从 13 条扩至 39 条，保留英文词空格、缺失文本、显式静音与五秒回退。Python 产物测试沿用已有夹具读取器，无需复制解析断言。
- **本地恢复**：新增 `TranscriptStore.committed_paths()`，验证输入路径、producer/schema、指纹及预期名称/大小/摘要；转写在网络操作前补记完成，零 HTTP、不增加 attempts，保留已知任务 ID。补记失败保留 marker 并退出非零。overwrite/reset、无身份、活动任务身份冲突、JSON 缺口、public、no-retry-failed、watch/prefetch 与 limit 由正式命令入口测试覆盖。
- **归档恢复**：环境与源路径预检后，先回滚旧事务，再验证新源，成功后才创建新批次。公开入口回归覆盖坏新源、坏旧日志、缺备份、活动 sidecar、工作目录内新源及正常新批次。
- **Pi 取消**：字幕 fetch/body 取消向上传播；最后一次输入身份 await 后紧邻 commit 检查。提交前中断保留任务并停止领取；提交开始后的取消保持完整提交或真实 I/O 失败结果。保留两种 execute 参数布局。
- **状态与调度**：开始尝试在一个持锁事务内保存请求身份与阶段；音频及下游 ASR 一次失效，注入 SQLite 写入失败后两者一起回滚。失败动作显式保留或终止可恢复状态。`decide_transcription()` 只处理快照，队列使用 deque，移除未使用的候选查询及单独指纹写入方法。

实施中另补三处衔接保护：新尝试发请求前撤销旧 marker（含预上传），避免失败 overwrite 后误恢复旧成功；`reconcile` 纳入有请求身份的 pending；两入口复用目标冲突预检，核对入口同时检查默认与已记录的目标，冲突保持状态并返回 2。独立只读复核确认这些修复闭合已复现路径。

最终本地验证环境为 **Windows / Python 3.12.10 / Node v24.16.0**：

- `python -m unittest discover -s tests -v`：**82/82 通过**。
- `node --test tests/test_pi_contract.mjs`：**69/69 通过，零跳过**。
- Python `py_compile`、不带 `--check` 的 `endpoints`、系统临时目录数据库 `status`、`git diff --check` 均通过。端点检查显示未配置端点；临时数据库显示无记录。

测试先复现失败，再修改实现；最终回归使用正式测试目录、临时文件/数据库与模拟 HTTP，不依赖忽略目录中的评估探针，未调用真实 ASR、Modal 或 GitHub。Ubuntu 22.04 / Python 3.10.12 运行时与完整 Pi `tsc` 尚未实测；Node 内置类型擦除通过只代表离线运行契约。用户数据、现有环境配置未参与 smoke。

[README](../README.md) 与 [AGENTS](../AGENTS.md) 已同步自动恢复、取消分界、先回滚旧事务及打包前暂停源写入等运行前提。流式上传、多进程领取、Pi 持久化恢复等第 7 节暂缓项保持独立规划。
