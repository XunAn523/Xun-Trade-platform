# 异步文件组合恢复与关闭合同

S07 延续双向 SPSC、既有 C11 MPSC 和 C++20 MPMC 锁队列的选型，不新增重发线程。
本合同用于显式文件组合，不能替代实际 SDK 会话、OMS 恢复和宿主机掉电验收。

## 关闭、超时与所有权

`JournalDispatchV1.close(timeout_seconds=...)` 按以下顺序执行：停止新准入，停止回报接纳，
排空已接纳的回报和日志关联，处理已经进入 SDK 的结果，最后 join 日志写者。
关闭期间不会开始新的 SDK 调用；完成后调用 tick 报错，重复 close 可安全返回。
该方法不关闭调用方拥有的 sink，也不释放账户执行权 fence。

截止时间耗尽时抛出 `AsyncJournalCloseTimeout`。线程、载荷、sink 与租约保持有效，
调用方可在阻塞解除后显式重试。未写出的回报不能被记为已持久化；写者封禁时转为待核对。
已接纳回报留在 ring 中直到消费；C ring 的 close 与 try_push 都在 CPython 3.10 GIL 下线性化，
close 之后推送明确失败，不能发生“返回接纳成功但排空已经结束”的关闭交错。
不允许重新初始化同一个原生 ring 绕过关闭。

`RuntimeShutdownCoordinatorV1` 只有在所有 drain participant 成功后才释放 fence。
旧实现会在 drain 失败后的 finally 中释放 fence，本步已修复。
失败进入 FAILED_DISARMED，显式 request_stop 可重试；成功完成的 drain/release 不重复调用。
抛异常的 participant 必须支持重试。release 本身失败时记录进度，仍不重新运行已完成 drain。

真实会话必须先停止 SDK 回报生产者和所有可能触发 SDK 的 worker，再释放执行权；
仅完成文件 owner 的 close 不能证明 SDK 已退出。外层协调器负责这条顺序。
写者 join 后 sink 仍持有文件租约，直到调用方 close；旧版本读取器只能在租约释放后接手。
不支持在活跃写者上热换队列、sink 或 generation。

## 有界核对与业务预留

`maximum_unresolved` 限制可能进入未决状态的活跃记录，默认等于新单与撤单保留上限之和。
在准入前预留核对位置，普通新单不能吃掉为撤单保留的位置；不是在故障发生后才扩展未决字典。
已有有界命令保留表同时存放核对元数据，完成历史仍受其总上限限制，不自动遗忘去重身份。

日志的 I/记录/字节额度在完成消费后回收，和业务/核对额度分开。
调用失败、日志失败、回报缺口或关闭时仍工作的命令保留保守核对标记。
`pending_reconciliation()` 返回有界快照；`health()` 报告核对上限、已占位置和需核对数量。

`resolve(ReconciliationResolutionV1)` 必须在传输工作收尾后，由注入的 verifier 核验
**已持久化的外部权威核对事实**，核对账户、epoch、命令、载荷哈希和证据哈希。
默认没有 verifier，调用会拒绝。相同证据幂等；错误身份/证据不改变状态。
此操作不释放 OMS 资金、不发送 SDK、不解除账户封禁；只有 OMS 自身已提交的业务事实能调整资金预留。
外部证据仍由其来源持久化，进程内 RESOLVED 不作为重启后的自动放行凭据。

## 恢复与代际切换

`compatibility.async_file_recovery_v1.recover_async_file_commands_v1(path, ...)`
在文件租约下调用原 FileJournal 校验 CRC、连续 LSN 和尾部有效前缀，再核对每个命令的身份与状态顺序。
默认上限为 144 个命令、8192 条记录、64 MiB 文件；超出任何上限都报错，要求显式检查点/归档恢复，
不能只取最近若干条丢掉较早未决事实。新增 FileJournal 可选 `max_recovery_bytes` 在扫描/修复前检查大小，
既有调用默认不改变。

| 最后已持久化事实 | 恢复结果 |
| --- | --- |
| COMMAND_PREPARED，尚无 CALL_STARTED | not_sent，仅事实分类，无重发动作 |
| CALL_STARTED / SUBMIT_UNKNOWN | reconcile |
| NATIVE_ACCEPTED | reconcile：格式不含可恢复的 SDK 映射或当前订单终态 |
| 合法 CALL_STARTED 后的 LOCAL_SEND_REJECTED | not_sent，无重发动作 |
| 身份变化、重复 CALL_STARTED、已接受/未知后回退为拒绝等非法顺序 | 拒绝恢复，要求外部核对 |

恢复接口只返回不可变事实列表，没有 SDK/重发接口。新 owner 要求两个 journal 初始为空且通道未使用；
未知初始状态或非空文件不能接给一个空 owner，防止丢失内存去重表后重复执行相同命令。
同账户换 generation 必须完成旧 worker 退出、持久化事实/资金核对及外部 fence 交接，
并在持久化 OMS 的幂等/恢复约束下使用新的日志身份。新文件本身不授予执行权，默认仍关闭。

文件写者改用 `retained_records=0`，只保留 LSN/回执，不把全部历史存进内存。
日志帧格式不变；旧读取器仍可恢复新文件。查询与归档从独立读面/检查点取得数据，不能从写者私有缓冲读取。

## 验收边界

子进程故障测试在发布前后、部分写入、fsync 后确认前、确认未消费、SDK 进入和返回后直接终止本轮子进程。
先写一笔已接受命令，再在第二笔注入故障，逐点核对日志前缀、恢复分类及独立记录的 SDK 次数。
`XUNTRADE_FAULT_EVIDENCE` 可指定本轮隔离输出目录保存 7 个点的 JSON。
测试不重启 WSL、不终止用户服务、不访问真实交易数据。
进程退出释放操作系统句柄的结果不等于宿主机掉电持久性；后者仍需目标环境补验。
