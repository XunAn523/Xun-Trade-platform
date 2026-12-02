# S09 连续热路径迁移判定

日期：2026-12-02。被测工具和实现提交：`cbbe921057865b7da70f43b0888490c4cab8727c`。
结论：**当前阶段不实施新增 C++20 迁移**。保留现有原生 SPSC、C11 MPSC、C++20 MPMC 锁队列与文件格式。
发现了需要继续优化的 Python 有界扫描开销，但本轮证据不能证明把某个连续阶段改成 C++ 会带来稳定完整链路收益。
没有把“不实施”写成“迁移完成”或“系统没有热点”。

## 工具和方法

新增 `tools/benchmarks/hybrid_profile.py`，分别剖析真实 owner 主线程和固定日志写者。
使用 S06/S08 的显式 FileJournal + 模拟 SDK 组件，每单两条命令记录、一条回报记录，维持逐次 fsync。
对 32/128/512 单分别跑 3 轮，每轮有未插桩参照与 cProfile+tracemalloc 插桩实验。
9 对、18 次实验合计 **4032 单**，全部完成，拒绝/失败/未决为零；没有影子 SDK 或第二份权威日志。
本工具新增两个测试验证真实 fsync、编码函数、精确副作用次数及插桩失败清理。

```powershell
uv run --locked --extra ci python -m tools.benchmarks.hybrid_profile --orders 32 128 512 --repeats 3 --output build/acceptance/S09/profile.json
uv run --locked --extra ci python -m tools.quality.run_acceptance --suite hybrid_journal --output-dir build/acceptance/S09/windows
```

cProfile 为各线程函数墙钟时间，不是逐函数 CPU；主线程范围含压测轮询、初始化、恢复及 Git 元数据读取。
写者 profile 是实际工作线程。两线程重叠时间、嵌套累计时间不可相加。
CPU 仅记录整段线程/进程差值。Windows GetThreadTimes 虽报告 100 ns 分辨率，
40 ms 实测探针的最小变化为 **15.625 ms**；0 ns 的小样本不表示没有计算开销。
tracemalloc 的峰值和前后保留分配差不等于分配速率，也不包含 C++ arena 或全部 RSS。

## 全部轮次

| 单数 | 轮次 | 未插桩耗时 ms | 插桩耗时 ms | writer fsync 自耗时 ms | Python 跟踪峰值 bytes |
| --- | --- | --- | --- | --- | --- |
| 32 | 1 | 177.737 | 178.084 | 49.9 | 404815 |
| 32 | 2 | 173.832 | 173.468 | 51.8 | 392027 |
| 32 | 3 | 172.462 | 193.416 | 50.1 | 382722 |
| 128 | 1 | 540.801 | 622.017 | 200.3 | 534378 |
| 128 | 2 | 540.332 | 640.294 | 192.1 | 519721 |
| 128 | 3 | 1954.843 | 15689.897 | 15340.7 | 524048 |
| 512 | 1 | 35879.686 | 11563.921 | 10465.4 | 1444284 |
| 512 | 2 | 2108.859 | 16979.962 | 14155.0 | 1447932 |
| 512 | 3 | 29301.621 | 4445.454 | 815.0 | 1440756 |

原始样本显示明显环境/调度/存储波动，未定位其系统级根因；不能把两列差异解释为插桩优化收益。
低 fsync 轮次中，写者 `_journal_command` 包含等待 owner 提供工作；它的墙钟耗时不能当成 C++ 计算瓶颈。
主线程大量时间在压测 `sleep`，这也不是生产 SDK 服务耗时。

## 候选阶段判断

| 候选 | 测量证据 | 当前决定 |
| --- | --- | --- |
| C++ 文件写者 | 慢轮 fsync 占据主要写者耗时；改写语言不会移除同等级同步 I/O | 暂不迁移；需目标磁盘稳定测量以及完整部分写/轮转/CRC/LSN/旧格式恢复对照 |
| JSON 编解码 | 512 单 encode 累计 80.8–87.2 ms，decode 63.0–72.1 ms；没有已验证的新边界格式和影子收益 | 暂不增加跨语言协议；先保持版本化格式和有界复制合同 |
| owner 准入/推进 | 512 单 `_needs_slot` 自耗时 373–887 ms，`_publish_lane` 207–683 ms，存在随历史/轮询次数增长的扫描 | 后续优先评估固定槽位计数/就绪索引，保留幂等、公平性和核对语义，再测是否值得迁移连续阶段 |
| 压测状态读取 | `snapshot` 和 `run` 包括全量轮询，不能混算成线上订单状态机开销 | 单独列出，下一轮可用有界完成采样改进测量工具 |

没有稳定的同机完整链路收益证据，因此没有选择 C++ 新实现或启用影子实例。
S09-01 已执行；S09-02/03/04 作为“实施迁移时的验证”本轮不适用，不能计为通过的 C++ 对照测试。
Windows 正式日志套件 **157 passed / 9 skipped**，另有 10 boundary subtests。
[固定提交 CI](https://github.com/XunAn523/Xun-Trade-platform/actions/runs/46879354599)
Windows、Ubuntu、ASan/UBSan、TSan 四项 success；Ubuntu 日志套件 162 passed / 4 skipped。
两平台构建、分片回归、静态检查与隔离 wheel 均通过；逐节点跳过与 wheel 哈希见 JSON。缺失生产 CPU/磁盘/SDK/SLA 的结论保持待补验。

原始目录 `build/acceptance/S09/`；[JSON 证据](hybrid-step-S09-2026-12-02.json)
保存所有正式样本、profile、分配摘要、源码和产物哈希。
早期 `thread_time` 逐调用探针受粗时钟量化影响，保留为探索记录，不用作逐函数 CPU 结论。
