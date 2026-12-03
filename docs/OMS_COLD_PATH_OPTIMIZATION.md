# OMS 冷通道优化与验收

按快照隔离、消费等待、flush 追踪的顺序交付。历史基线和长尾定位保留在 `docs/benchmarks/`，不覆盖旧数据。

三步已完成，代码与九轮复测结果见[交付验收报告](benchmarks/oms-cold-optimized-2026-12-03.md)。

## 第一步：快照进程隔离

运行组合增加独立 `snapshot` 进程。OMS consumer 不再构造查询视图、不序列化或写快照。
snapshot 从 `min(durable_seq, oms_applied_seq)` 限定的 WAL 连续前缀重建自己的 reducer，独立完成 view、JSON、fsync 和原子替换。
不复制主消费线程的订单字典，没有向慢快照线程传递全量状态或无限增长的消息队列。
代价是一份额外的有界订单状态及 WAL 读取；当前固定 WAL 不回收，未来回收必须考虑查询投影的恢复前缀。

查询文件明确标记 `query_consistency=durable_prefix`、`snapshot_seq`，可能落后实时 OMS；
`read_model().query_status` 返回消费水位、滞后事件数、快照 worker 存活及故障标记。
`snapshot_written_seq` 只在原子文件发布成功后推进。重启回放不会用较旧前缀替换较新文件，不会再次调用 SDK。
故障只标记 `snapshot_fault`，不设置 EMS integrity fence；完整关停则必须等待查询水位追平，否则报告未完成。

共享 RAM ABI 从 3 升到 4，必须全进程一起重启；持久化 512 字节协议不变。
snapshot 使用 role=9、ready/stop/pause 位=32，保留原生驱动的停止位=16。

验收包含：快照写入被人为阻塞期间 32 单全部执行、OMS/WAL 到达 65 条事实而快照仍为 0；
杀掉快照进程后 OMS 仍处理新增控制事实，重启后查询前缀追平且 SDK 调用数不增加；
模拟快照磁盘异常时故障可见、查询成功水位不推进、执行通道不被封禁。
原生 CTest 9 项和原有双通道回归通过，逐步验收记录保留在本地 `build/acceptance/`。

## 第二步：积压时排空，空闲时自适应等待

OMS 每次消费最多 1,024 条，有进展立即继续下一轮；没有进展才调用释放 GIL 的 C++20 waiter。
waiter 检查 live ring 和 durable 水位，开始空闲时最多短轮询 10 μs，随后请求 50 μs 到 1 ms 的渐进等待。
检查 stop/pause，不引入向 EMS/capture 发起的唤醒系统调用，也不把忙轮询永久放在 Python 消费循环里。
实际唤醒仍受 OS 调度影响，1 ms 请求上限不是延时保证。

Windows 使用进程私有的高分辨率 waitable timer，若不可用则明确报告标准 timer 模式；Linux 使用 C++ 纳秒 sleep。
`oms_wait_mode` 的 1/2/3 分别标识上述三个模式。没有修改系统全局计时分辨率、优先级或亲和性。
API 依据：[Microsoft CreateWaitableTimerExW](https://learn.microsoft.com/windows/win32/api/synchapi/nf-synchapi-createwaitabletimerexw)。
共享 RAM ABI 升到 5，持久化格式不变。新增原生测试验证空闲、有 live 事件、有 durable 补读、暂停和停止状态；Python 验证等待与关闭生命周期。

## 第三步：flush 墙钟 / CPU 配对与批次排队

诊断模式在 WAL 编码、数据写入、数据 flush、标记构造/写入、标记 flush 的原有墙钟区间旁记录线程 CPU 增量。
trace 7–11 仍表示墙钟区间，12–16 表示对应 CPU 增量；key 是同一批次末尾序号，timestamp 与对应墙钟结束点一致，value 是 CPU 纳秒。
统计输出非 CPU 时间估计 `max(0,wall-cpu)`；它包含 I/O 等待和调度等待，不能仅凭该数值认定具体硬件或驱动有问题。
Windows 线程 CPU 计数有实际粒度，不能把短区间的零增量解释为绝对零 CPU；读取失败显式记为 unavailable。
依据：[Microsoft GetThreadTimes](https://learn.microsoft.com/en-us/windows/desktop/api/processthreadsapi/nf-processthreadsapi-getthreadtimes)。

对每个批次，还输出第一条事实发布→最终编码开始、最终编码→durable 的耗时，以及各 I/O 阶段，定位先前批次造成的排队。
capture 的采样点位于发布 captured 水位之后，可能晚于 WAL 观察到水位，因此它与编码开始之差只作为估计，不用于错误判定。
OMS 和 snapshot 的探针分别写入各自的有界 RAM 记录，工作退出后才导出；完整性统计仍验证 WAL、主 OMS、查询投影和 SDK 调用。
该诊断默认关闭，既不取消 flush，也不改变落盘回执合同。
