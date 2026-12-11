# Python Pipeline 历史缺陷登记

截至基线 `ab4f8aa` 的本地 Git 历史共有 16 个提交。按能观察到的失败行为归并，在 Python 范围内确认 17 个可复现的缺陷。17/17 有属性测试，17/17 有旧版失败和新版通过的证据。分母只包括下表的已复现缺陷，不代表所有可能的输入或未记录的用户反馈。

运行 `python benchmarks/history.py` 在临时目录加载各版本源码，执行相同的行为检查。所有 HTTP 都由进程内替身提供，状态保存在真实的临时 SQLite 库。脚本断言旧版属性为假、新版为真。异常导入、签名不匹配和准备失败均会中止脚本。[原始记录](../benchmarks/history.jsonl) 中每行关联下表一个 ID。

| ID | 失败版本 | 精简反例与必须满足的属性 | 生成器与测试 |
| --- | --- | --- | --- |
| invalid-time | 60b2d4a | start 为 -1 的段必须拒绝 | 非有限值、负数、倒置区间和类型混淆，test_bad_segments |
| missing-result | 60b2d4a | 空对象不能成为静音结果 | 畸形字段和缺失内容，test_missing_result |
| changed-video | 60b2d4a | 同路径视频从 3 字节变为 7 字节，两阶段失效 | 来源变更及重置组合，test_reset_and_changed_source |
| re-extract | 60b2d4a | 重新提取后不能沿用旧转录完成状态 | 随机注册和提取操作，Lifecycle.register_and_extract |
| audio-reset | 60b2d4a | 重置已完成的音频必须使下游回到待处理 | 阶段及来源变化，test_reset_and_changed_source |
| id-phase | f0cffba | 收到 task ID 后立即中断，ID 与 polling 同时可见 | 预取深度、过期阶段、参数变化，test_poll_restart |
| failed-text | b3a1ec8 | failed 携带非空文本仍需拒绝 | 嵌套层级、状态、任意文本，test_nested_failure |
| local-recovery | b3a1ec8 | 文件写完后数据库提交失败，重跑不再发 POST | 同异步、重启、校对、篡改文件，test_local_commit |
| recorded-owner | e976268 | 另一组占用了目标 TXT，即使覆盖也不得发送请求 | 输出类型、覆盖、选组，test_recorded_owner |
| stem | 6107e99 | a.2 [BV100000_p1] 不能截断为 a | Unicode、多点标题、分段号、扩展名，test_stem |
| json-owner | ab4f8aa | 另一组记录了目标 JSON，分组校对也必须报告冲突 | 输出类型与覆盖组合，test_recorded_owner |
| prefetch-fallback | ab4f8aa | 预取 1 时异步提交返回禁用，改走同步请求 | URL、认证头、预取深度，test_route |
| overwrite-restart | ab4f8aa | 旧输出存在，覆盖时轮询中断，重启必须继续 GET | 预取深度和 JSON 开关，test_overwrite_restart |
| unknown | 60b2d4a | POST 超时后重跑不能再次 POST | 路由变更和预取深度，test_unknown |
| request | 60b2d4a | 从默认语言改为 en 时原结果失效 | 语言、词时间戳和新增 JSON，test_changed_request |
| modal | 60b2d4a | 200 秒录音的 Modal 自动模式应走同步 | URL、头和预取，test_route |
| subtitle | 60b2d4a | 成功轮询后不得再请求 subtitle | 多种重启路径下检查完整请求序列，test_poll_restart |

## 调查范围与额外防线

- GitHub 查询命中 PR #1、#2、#3，对应合并提交 946587c、454bc47、4e75af3。没有查到独立 Issue。未将合并提交重复计数。
- 初始版本 60b2d4a、可靠性变更 f0cffba、b3a1ec8、e976268、da981f0、客户端调整 6107e99、路径修复 ab4f8aa 都纳入调查。通过 cdf9779 的父版本恢复阅读两份已删除的设计文档，核对 da981f0 的 test_outputs、test_state、test_transcribe 及 6107e99 的测试删减。
- 4be0f11、bf64a9b 是文档，d919b2f 是依赖管理。0b1e8b2、f15193f 及两轮可靠性工作中的归档恢复、上传、分片和 Pi 取消处理属于其他模块。它们不列入 Python Pipeline 缺陷分母。旧库备份迁移、legacy 认领及旧完成标记不再存在。
- 额外测试覆盖单文件替换、混合文件集、并发注册、进程互斥、watch 期间追加、路径越界、重试延迟、旧库拒写和 Pi 文件跳过。这些防线未通过历史失败证据的部分不计入 17 个缺陷。
- 运行 `python benchmarks/seeds.py` 可在独立进程使用 17、12345、20261212 三个种子复跑状态机与故障注入。测试代码见 [属性](../tests/test_properties.py)、[边界](../tests/test_boundaries.py)、[CLI](../tests/test_cli.py)。
