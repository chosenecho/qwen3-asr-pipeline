# P4 / P5 安装包验收

按[实施计划](../../docs/TRANSCRIPT_CONTRACT_PLAN.md)和[联合验收表](../../docs/TRANSCRIPT_CONTRACT.md#joint-acceptance)执行。以下命令从 Pipeline 根目录运行。用 Python 3.12 或更新版本，`$trial` 为实验目录，`$wheel` 指向待测安装包，`$media` 为隔离的输入目录。对每个版本使用不同的虚拟环境、输出库和日志路径。将名为 bench 的端点配置指向独立实验服务，凭据不要放在日志中。

```powershell
uv venv "$trial/env" --python 3.12
$python = "$trial/env/Scripts/python.exe"
uv pip install --python $python $wheel psutil "jsonschema[format]"
& $python -I benchmarks/contract/profile_cli.py "$trial/cli.json" $media -o "$trial/out" --endpoint bench
& $python -I benchmarks/contract/verify_library.py "$trial/out" --verify-source
```

- `-I` 隔离工作区和 PYTHONPATH。配对之前按 [Server 实机验证](../../../qwen3-asr-server/benchmarks/contract/README.md)预热。记录脚本返回码，保留两端证据。分别测首次、全量跳过、只新增一份、已知任务无缓存恢复、离线重建及强制核验。老 CLI 只参加适用的基线和互通测试。
- `profile_cli.py` 计时从调用 CLI 入口到返回，排除导入及服务启动。CPU 和平台 I/O 计数仅覆盖主进程。子进程、源文件实际读取与设备缓存另测。每次摘要和上传记录逻辑文件字节。请求、轮询、等待、提取、探测、发布与落盘有嵌套，耗时不能相加。失败的阶段可能没有返回值。
- `verify_library.py` 用于全部交付成功且保有原件的 v1、v2 或混合库。只读核对 SQLite、三件套、摘要、ID、Schema、语义和响应离线重建。加 `--verify-source` 会全读输入文件，务必放在计时与缓存实验之后。输出含文件名和摘要，需保存在私有目录。
- 回退时停写并核对未完成任务、待清理项及新交付。使用 SQLite 一致性备份并保存同一时点的输出、响应及源文件清单。恢复时先独立保全升级后的库和文件，再按匹配版本恢复整组基线。核对 ID、摘要和旧 CLI 重跑行为。直接打开三个路径的外部程序可能读到替换中的文件，应通过已提交状态及整组摘要确认。

## P5 / P6 分段映射与协商复验

按[放行与回退约定](../../docs/TRANSCRIPT_CONTRACT_PLAN.md#p6-results)分别记录发行包与回退包的摘要。0.2.0 默认打开 `asr_m5.ACCEPT_PARTIAL` 和 `asr_piecewise.ACCEPT_NEW`。在源码目录外运行安装包，用同一短样本核对 5.2 协商与分段映射，另在 5.1 上确认普通任务省略申请位。按[联合标准](../../docs/TRANSCRIPT_CONTRACT.md#partial-gates)核对 v1、v2 两种交付。

回退包保留 v5 任务库和两种文档的读写能力，仅关闭两个新增入口。新分段输入应退出 2、零提取、零 POST。普通输入仍严格交付。另在发布包已绑定 ID 后中断，回退包按原请求查询，不得重发。对历史库副本分别做完整跳过、派生修复、全部重建和等长损坏恢复，核对原 ID 和三件套字节。禁止在生产 CLI 增设绕过参数。

候选整片运行加 `--keep-audio`。用相同上传字节独立直送 M5，核对 PCM、逐批前向和原始秒值。对每个成功交付按源帧表独立重算全部词和字幕端点。库中有失败任务时按任务分开检查，不能用只适用于全成功库的脚本替代失败核对。发生终态失败须确认没有伪造的完成响应、三件套或清理请求。失败片不计算全片推理增量，不纳入两版都能完成的五对性能样本。
