# S07 故障恢复与生命周期预验收

日期：2026-12-02。实现提交 `e06f537cd02b204458510fe232f6b303256e6cd5`；
确定性测试修复 `f957804bc018e00e007514bb59b1b52ab1955da2`。
显式 FileJournal / 模拟 SDK 组合通过本地功能预验收；实现提交的 Windows、Ubuntu、
ASan/UBSan、TSan 四项 CI 全部通过。真实 SDK、隔离 PG、生产性能和宿主机掉电仍待补验。

实现与使用边界见[恢复与关闭协议](../ASYNC_FILE_RECOVERY.md)。
修复了生命周期排空失败仍释放 fence 的问题；现在只有全部 drain 成功后才释放所有权，
失败后可重试且不重复已完成步骤。回报 C11 ring 的关闭与推入在 GIL 下线性化，
已接受回报继续排空；原生扩展关闭竞态有 Python 线程测试，不能称为 C 扩展的 TSan 证明。
有界核对表和恢复输入预算拒绝静默丢弃历史；没有外部持久化核对证据不能解除未知结局。

## 故障用例

| 编号 | 证据节点与结果 |
| --- | --- |
| S07-01 | `test_crash_boundary_recovers_valid_prefix_without_resending`：7 个隔离子进程退出点；恢复保留前一已接受订单，部分尾帧 257→209 字节截断；其他有效前缀不变 |
| S07-02 | 同一参数化测试覆盖 SDK 进入及返回；此前测试覆盖回报日志失败；已进入 SDK 的 c1 保留核对状态，重复恢复无新增副作用 |
| S07-03 | `test_reconciliation_reserves_capacity_and_does_not_release_oms_money`：潜在未知结局在准入时占槽，撤单有保留额度；没有验证器/身份或哈希不符时拒绝解锁；资金状态不随日志额度释放 |
| S07-04 | `test_owner_timeout_retains_file_and_fence_then_shutdown_retry`、`test_old_reader_handoff_requires_join_and_explicit_sink_release`：超时保留文件与 fence；join 及显式 sink 释放后旧读取器才能打开；非空日志拒绝以空 owner 重启 |

| 终止点 | 恢复记录数 | 已记录模拟 SDK 副作用 | 文件字节：恢复前→后 |
| --- | --- | --- | --- |
| before_publish | 2 | prior | 209→209 |
| after_publish | 2 | prior | 209→209 |
| partial_write | 2 | prior | 257→209 |
| after_fsync | 3 | prior | 306→306 |
| completion_unconsumed | 3 | prior | 306→306 |
| sdk_entered | 3 | prior、c1 | 306→306 |
| after_return | 3 | prior、c1 | 306→306 |

以上持久化记录均保守恢复为需核对；恢复 API 不提供自动重发。
这证明测试进程退出后的文件恢复，不代替断电、磁盘控制器缓存或远程存储等级验证。

## 构建与正式检查

Windows 干净实现提交及测试修复提交分别运行 `hybrid_journal`：均 **155 passed / 9 skipped**，
另有 10 boundary subtests。Windows 跳过为 6 个 POSIX / Linux 节点与 3 个隔离 PG 节点。
Ubuntu 实现提交为 **160 passed / 4 skipped**：3 个 PG 节点和仅在非 Linux 验证拒绝行为的节点。
新增恢复测试 21 项、关闭测试 7 项，并纳入生命周期与故障监督回归。

[实现提交 CI](https://github.com/XunAn523/Xun-Trade-platform/actions/runs/46872244800)
另通过 Windows native_core 282/34 skip、Ubuntu 312/4 skip、两平台 reference 54/2 skip、
CMake/CTest、静态规则、依赖哈希和隔离 wheel。完整跳过节点保存在 JSON，跳过不算成功。
本机 WSL 仍不可用；Linux 结果来自远端 CI。

本地隔离 wheel 从验证过的 sdist 构建，加入回报 ring 关闭与默认关闭组合的烟测：
wheel SHA256 `907671be005a6c1c8491f75bcaa188efc88a1537bcc7f9746a13e2b4b58c12c4`；
sdist SHA256 `1df3bd772fc27ab3def7bead6bb213cb042dc14bfb61ef78e65d1a2de4d7c492`。
32 单有限突发全部完成，SDK 32 次、命令记录 64、回报记录 32，收尾传输额度为零。
此测量不作为持续吞吐或延迟 SLA。

## 保留的失败记录

S06 证据提交的[重复 CI](https://github.com/XunAn523/Xun-Trade-platform/actions/runs/46866150782)
在 Windows 出现 118 passed / 9 skipped / 1 failed：
`test_unavailable_postgres_does_not_block_command_or_callback_ack` 未在 150×10 ms 观察窗口内看到连接失败计数。
下单与 ACK 断言通过；没有证据把失败归因于交易逻辑。原日志与 zip 哈希保存在本步 JSON。
修复改用受控连接门闩：先证明后台连接受阻期间下单及 ACK 已完成，再释放故障并观察失败计数。
不再依赖真实端口拒绝时机；修复后的[独立 CI](https://github.com/XunAn523/Xun-Trade-platform/actions/runs/46873544645)
Windows、Ubuntu、ASan/UBSan、TSan 均 success。

全部命令、源码/锁/扩展/原始产物哈希、逐项 skip 和 CI 摘要见
[JSON 证据](hybrid-step-S07-2026-12-02.json)。原始产物目录 `build/acceptance/S07/`。
回退保持默认组合关闭；不得在活跃写者上替换队列，不得把“恢复读取成功”当作重新开仓授权。
