# 日志通道三层对照基准

S05 基准入口为 `python -m tools.benchmarks.journal_channel`。生产选型仍为双向 SPSC；
锁队列只存在于对照工具中。所有 C++ 目标均要求 C++20。

| 层次 | 两组共同条件 | 解释边界 |
| --- | --- | --- |
| 纯 C++ | 64 字节消息、同容量预分配队列、逐消息 semaphore、确认消费后回收在途额度 | 原生有锁环与 SPSC 的队列往返；无 Python、无持久化 |
| Python 边界 | 512 字节槽位、单 owner/写者、相同 codec、Event 唤醒、owner 最多 100 µs 休眠 | Python Queue 与 C++ 绑定的组合对比，包含语言和分配差异 |
| FileJournal | 上述边界加同一 FileJournalSink，每请求一条记录、同步 fsync、关闭后恢复核对 | 不包含 SDK、风控和完整订单链路；不是 S00 的交易基准 |

生产通道有自己的二值唤醒 latch。Python 对照使用公共 Event 等待，原生 latch 仍随发布更新但不供本基准等待；
纯 C++ 对照使用相同逐消息 semaphore。结果不能作为生产唤醒策略的优劣结论。

从固定干净提交构建 CMake Release 后运行（Windows 原生可执行文件在 `Release` 子目录）：

```bash
python -m tools.benchmarks.journal_channel --native-bench build/cmake/xuntrade_journal_queue_bench --count 256 --capacity 16 --rates 100 0 --repeats 3 --journal-root /tmp --output build/acceptance/S05/channel.json
```

`rate=0` 表示同一计划到达时间的有限突发，不表示无限速稳态。其他速率使用固定计划时间，
不因完成速度移动下一次到达；完成延迟从计划到达计起，另报发生器迟到。请求数最大十万，
在途最大 4096，单轮计划最多 120 秒；历史样本由请求数有界。工具内部不会丢弃不理想轮次。
每完成一轮写出 JSON，保留所有轮次；异常退出不能算该矩阵完成。

报告含 P50/P95/P99/P99.9、样本数、CPU、RSS、拒绝及排空。
RSS 是进程生命期峰值（含导入和历史样本），Python 多轮共用进程，不能据此推算单轮稳态占用。
纯 C++ 分配计数只覆盖两个队列的存储分配；Python 不声称提供累计分配次数。
少量样本的 P99.9 接近最大值，不能作为稳定尾分布证据。

同一层、同一负载和拒绝预算内才可比较。未定义生产 SLA/持续时间、发生器明显迟到，
或两组拒绝差异很大时，不给出生产容量及收益达标结论。

构建交付入口 `python -m tools.quality.wheel_smoke` 验证 sdist 中上游头文件、许可证、依赖清单与源码一致，
从 sdist 构建 wheel，并验证 wheel 的 MIT 许可证；隔离环境使用 `-I`、不可用的 CC/CXX，
完成原生自检、异步日志写入、关闭、恢复比对。CI 登记 `hybrid_journal` 和独立 Linux sanitizer 构建。
