# S04 Python 绑定与固定写者预验收 — 2026-12-02

运行代码提交：`6eb92661e268bb717ef01a817cd21c0ec93d2a9d`。
测试等待/清理修正提交：`b4c2daab285e41cb24c47d63d12d1373b0472e9a`，未改变运行代码。
结论：S04 本地组件预验收通过，可以进入 S05 对照与打包；生产性能及发布条件仍未验收。

## 正式验证

| 范围 | Windows | WSL |
| --- | --- | --- |
| hybrid_journal | 34 passed / 1 POSIX skip | 35 passed / 0 skipped |
| native_core | 282 passed / 34 skipped | 312 passed / 4 skipped |
| CMake 含 CPython 扩展 | CTest 2/2 passed | CTest 2/2 passed |
| S02 修改测试的补验 | 已包含在 native_core | journal_batch 86 passed / 3 PostgreSQL skip |

原生扩展实际加载，不使用 fallback；两平台 setuptools 与 CMake 均编译新绑定，标准仍为 C++20。
hybrid_journal 和 native_core 另有包边界 subtests 通过。Linux native_core 使用运行代码提交，随后在测试修正提交补验 hybrid_journal/journal_batch；
其余正式结果均对应测试修正提交。所有正式产物的 source 为 clean。
[机器可读证据](hybrid-step-S04-2026-12-02.json)保存确切 SHA、节点、跳过原因、日志与命令。

## 发现与修正

- 独立解释器首先导入 FileJournalSink 时触发现有兼容包循环导入。兼容包改为按需导出，保留原公共名称；新增首导入与全部导出检查，不加载厂商 SDK。
- Linux 首轮正常退出用例触发默认 2 秒关闭超时。该用例现在显式给 5 秒收尾预算、30 秒子进程上限；短期限保留所有权仍由故障测试验证，运行时默认值未放宽。
- Windows 首轮 native_core 的容量子进程检查及 fsync 故障用例失败。故障用例改为 10 秒诊断等待，并在写者退出后才恢复被替换的 fsync。
  随后串行完整回归通过，容量工具按原 30 秒子进程期限独立复验也通过。首轮容量子报告位于 pytest 临时目录，已被后续运行清理，
  只能保留其断言失败和耗时，不能确定该次失败的具体子进程原因；未将复验解释为生产稳定容量保证。S05/S10 仍需保留独立输出并验证压力下表现。

首次失败日志在 JSON 的 diagnostic_failures 中，不计入通过结果。最终依据是固定源码后的正式复验。

## 验收映射

| 编号 | tests/test_async_journal_channel.py 主要节点 | 结果 |
| --- | --- | --- |
| S04-01 | test_native_configuration_rejects_invalid_values；test_native_payload_requires_owned_immutable_bytes；test_inputs_are_copied_and_multiple_journal_ranges_stay_separate；test_python_receive_allocation_failure_settles_and_fences | 类型、整数越界、可变缓冲拒绝；独立复制；Python 接收分配失败以 not_written 收尾 |
| S04-02 | test_inputs_are_copied_and_multiple_journal_ranges_stay_separate；test_invalid_sink_receipt_never_becomes_a_durable_completion | journal 11/22 的 LSN 分别 1..2、1..1；错误/伪成功 receipt 不变成 durable |
| S04-03 | test_async_and_sync_files_have_identical_logical_records_and_old_codec | 同步/异步记录在排除时间后相同，旧 FileJournal 能恢复 Unicode/转义身份记录 |
| S04-04 | test_close_releases_gil_and_timeout_retains_file_lease；test_close_requires_completion_handling；test_handler_failure_keeps_completion_and_credit；test_explicit_shutdown_allows_normal_interpreter_exit | join/原生等待不阻塞写者取 GIL；超时保留文件租约，未处理确认不释放额度；显式关闭后解释器正常退出 |
| S04-05 | test_tradecore_package_boundary；check_tradecore_boundary.py | 通用模块无 legacy/SDK 导入；固定写者直接调用同步 FileJournal，没有 GroupCommit 嵌套队列 |

另验证第二写者不能夺取 sink、错误 owner 线程、fork 后拒绝访问、缺少扩展不 fallback、未知 payload 版本封禁及失败后的尾请求排空。

## 复现与使用

```bash
python -m tools.quality.run_acceptance --suite hybrid_journal --output-dir build/acceptance/S04/<platform>-verified
python -m tools.quality.run_acceptance --suite native_core --output-dir build/acceptance/S04/<platform>-core-final
python -m tools.quality.run_acceptance --suite journal_batch --output-dir build/acceptance/S04/<platform>-journal-verified
```

接口与示例见 [原生通道合同](../NATIVE_JOURNAL_CHANNEL.md#s04-python-固定写者)。已登记 hybrid_journal；CI 专用步骤和 wheel 复验在 S05 接入。
默认 Consumer UDS、mmap 与 SDK 入口未改动。当前只交付日志组件，票据不能替代持久化成功；durable 完成也不能替代交易执行权检查。
真实 SDK、PostgreSQL、生产磁盘、长运行和宿主机故障持久性均待后续验收。
