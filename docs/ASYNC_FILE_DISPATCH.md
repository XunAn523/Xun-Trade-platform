# 异步文件日志执行组合 v1

S06 新增 `xuanling_tradecore.ems.journal_dispatch_v1`，兼容层工厂为
`xuanling_tradecore.compatibility.async_file_gateway_v1.compose_async_file_gateway_v1`。
这是显式、默认 `enabled=False` 的同步 FileJournal 组合入口。验收首先覆盖模拟 SDK；
工厂不加载 SDK、不登录、不创建会话、不授予执行权，不修改默认 UDS 或 mmap Consumer 的入口。

## 线程、额度与状态

| 参与者 | 可以做的工作 | 边界 |
| --- | --- | --- |
| 固定 owner | 准入、状态推进、发布命令/回报日志、处理完成、调用 SDK | 原创建 PID/线程；tick 禁止重入 |
| 固定日志写者 | FileJournal append_batch/fsync、发布完成 | 不执行 SDK，不处理资金状态 |
| SDK 回报线程 | 把不可变 CallbackFactV1 放入原有 C11 MPSC | 不直接修改订单或发布日志；溢出置缺口 latch |
| 计算池 | 原有 C++20 有界 MPMC 锁队列 | 本步不替换、不隐式增加 worker |

owner 独占 AsyncJournal 完成消费者与回报 ring；两个 owner 不能共用同一完成消费者或 ring。
命令按账户/epoch、command_id 和 client_id 去重，撤单只接受同 owner 已确认接受且尚未终结的目标映射。
相同操作下 SDK 返回已分配给别的命令的 native_id 时，进入待核对，不复用该映射。

| 当前状态 | 触发 | 下一状态与允许的行为 |
| --- | --- | --- |
| QUEUED | owner 获得日志槽位 | 发布 CALL_STARTED → WAIT_CALL_STARTED；SDK 次数为零 |
| WAIT_CALL_STARTED | 本 journal、本 generation、本 ticket 的单条有效 LSN 确认 | READY_NATIVE；错误身份/LSN/失败结果封禁并待核对 |
| READY_NATIVE | 再检查账户 epoch、fence、armed、kill switch、业务预留及最新期限 | 有效才调用一次；失效 → NOT_EXECUTED |
| RESULT_PENDING | SDK 已进入，结果尚未发布日志 | 继续发布 NATIVE_ACCEPTED / LOCAL_SEND_REJECTED / SUBMIT_UNKNOWN；不能再次调用 SDK |
| WAIT_RESULT | 结果日志已发布 | 确认后 → ACCEPTED / REJECTED / RECONCILE |
| 任意已进入 SDK 状态 | 返回异常、回报/日志完整性故障 | 保留副作用证据和保守待核对状态，不自动重发 |

`admit()` 成功只表示 owner 保留了有界状态，`try_submit()` 成功只表示日志发布；两者均不是交易接受。
没有接受外部“已持久化凭据”的公共下单方法，也没有 skip-journal 开关。
`DispatchCommandV1.deadline_ns` 必须与 owner 的时钟一致：默认使用同机 `time.perf_counter_ns()`，
注入测试时钟时调用方也必须使用该时钟。Windows CPython 3.10 的 `monotonic_ns()` 可能使用
粗粒度 GetTickCount64，不能与 QueryPerformanceCounter 的期限混用，也不能直接传跨主机或墙钟时间。
同步 Gateway 保留原语义；只抽取共享的私有 native 调用/异常归类函数，原 C0–C4 标记顺序保持一致。

新单、撤单保留表分别有上限，默认 128/16；已完成记录在本步仍保留，以防忘记去重事实。
达到保留上限即停止该 lane 新准入，不以删除旧记录假装持续容量。S07 继续完成核对与生命周期收口。
日志在途由 S03/S04 的 I/记录/字节预算覆盖；Python 关联在发布前预留，发布后不扩展 ticket 字典。
回报 ring 和 owner 回报工作表各有独立固定上限，应合计计入整机预算，不把两个上限当成一个共享额度。

## 调度和回报

每轮先收日志完成、再取有限回报，再按轮转优先级发布回报/结果/撤单/新单日志。
轮转在 I=1 时也提供推进机会，避免回报持续占用唯一槽位。各 lane 另有单轮条数预算。
SDK 的首选 lane 每轮交替，仍受撤单/新单各自预算与轮次耗时预算约束。

SDK 调用可能阻塞 owner，耗时预算不能抢占已经进入的 SDK。
超预算停止本轮后续调用，记录 max_native_ns、max_round_ns、budget_overruns、队列/确认/回报年龄。
这些计数是观测值，不表示已满足低延时 SLA。慢计算占用 owner 的时间也会计入后续队列年龄。

CallbackFactV1 必须包含账户、场所、会话、epoch、命令、native_id、固定生产者及递增序号。
只接受已进入 SDK 命令的匹配事实；提交函数返回前到达的回报保留在 MPSC，随后由 owner 关联。
重复序号不再次写日志，序号缺口、未知身份和溢出封禁未来调用。终态标记只有事件日志确认后才可见；
标记终态不会自行释放 OMS 资金预留。真实 SDK 的标准化映射和执行权适配还需现场集成验收。

## 已验证入口和未接入部分

离线入口（只创建假 SDK）从干净提交运行：

```bash
python -m tools.benchmarks.async_file_dispatch --orders 32 --output build/acceptance/S06/normal.json
python -m tools.benchmarks.async_file_dispatch --orders 32 --sdk-delay-us 2000 --owner-delay-us 1000 --output build/acceptance/S06/slow.json
python -m tools.quality.run_acceptance --suite hybrid_journal --output-dir build/acceptance/S06/journal
```

驱动记录真实文件恢复数量、原生 MPSC、唯一 owner/写者线程、逐样本 SDK/刷盘/完成时间以及资源数据。
负载是有界突发，不宣称稳态容量。工厂需要应用注入 `ExecutionAuthorityV1` 提供器；该提供器必须从实际
执行权、kill switch 和 OMS 预留取得当前证据，不能把测试中恒为真的提供器用于生产。

本步没有把现有 Consumer 执行桥、EMT mmap worker 或 ExecutionSessionRuntime 的生产路由切换到新组合。
这些入口进行回归，接入真实会话仍单列待补验。S07 前不宣称关闭/崩溃/回退合同已全部实现。
