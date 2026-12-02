# S06 owner 执行屏障预验收

日期：2026-12-02。实现提交：`7d77f4015bd8559f5f97024595c14b067bfdc502`。
本步验证显式异步 FileJournal + 模拟 SDK + 原生 C11 MPSC 回报组合；生产入口未启用。
Windows 本地功能、Windows/Ubuntu CI 和独立 sanitizer 均通过。

新增通用 owner 状态机、兼容层工厂、有界离线驱动以及 33 项定向用例。
固定写者与 SDK owner 分线程，完成消费者和回报 ring 不允许两个 owner 共用；
旧同步 Gateway 只抽取共享私有 native 调用原语，日志与 C0–C4 时序不变。
具体状态、身份、预算与使用边界见[接口说明](../ASYNC_FILE_DISPATCH.md)。

## 用例与结果

| 编号 | 验证内容 | 观察结果 |
| --- | --- | --- |
| S06-01 | 真实 FileJournal 写入门控，扣住 CALL_STARTED 后多轮 tick | 确认前 SDK 为零，确认后只调用一次；旧读取器恢复 CALL_STARTED/NATIVE_ACCEPTED |
| S06-02 | 重复确认、错误 generation/journal/LSN，共享消费者、跨线程调用 | 无重复执行或跨命令解锁；错误身份封禁，错误调用拒绝 |
| S06-03 | 等待期间撤销 fence/armed/kill switch/预留，修改 epoch/账户或耗尽期限 | 最新条件无效即 NOT_EXECUTED，保留已写事实，SDK 为零 |
| S06-04 | 回报早于返回、重复/错身份/序号缺口、两个 producer、ring 溢出；I=1 与新单满额 | 回报由 MPSC 进入且 owner 写日志；确认后标记终态；撤单/结果/新单有预算和轮转推进 |
| S06-05 | 真实文件的正常与慢 SDK/owner 两组驱动；既有入口回归 | 单轮耗时、SDK 耗时及队列年龄可见；旧 Consumer/调度器/执行权路径通过本平台可执行节点 |

Windows 正式 `hybrid_journal`：**119 passed / 9 skipped**，另有 10 boundary subtests。
6 个 POSIX 节点需要 Linux，3 个 PG 节点需要隔离数据库，逐节点原因在 JSON 中。
本步新增 33 项全部通过；没有把跳过项算成功。Ruff、包边界、type-ignore 原因、敏感内容和 diff 检查通过。

## 组合测量

两组均提供 32 个命令，完成 32、拒绝/失败/未决为零；SDK 次数 32，唯一 owner/写者各一线程且互不相同。
恢复命令记录 64、回报记录 32。结束时日志描述符/记录/字节、owner 日志关联和回报工作表均为零。
命令去重/业务状态仍保留 32 条，不能当作日志传输额度泄漏。

| 指标 | 正常 | 注入 SDK 等待 2000 µs + 每轮 owner 等待 1000 µs |
| --- | --- | --- |
| 完成耗时 | 164.450 ms | 1552.727 ms |
| 最大 owner 单轮 | 0.472 ms | 16.575 ms |
| 最大 SDK 占用 | 0.045 ms | 16.246 ms |
| 2 ms 轮次预算超限次数 | 0 | 32 |
| 最大准入排队年龄 | 103.014 ms | 307.168 ms |
| 最大日志确认等待 | 16.355 ms | 47.538 ms |
| 峰值日志在途 | 12/16 | 6/16 |

这是有限突发正确性/可观测性测量，不是低延时 SLA 或稳态吞吐验收。
Windows sleep/调度使微秒级注入实测接近毫秒量级；记录实际值，不把请求的等待时间当成真实耗时。
CPU 计时量化使正常小样本记录为 0 ns，该值不表示没有 CPU 开销。
完整逐样本数据和源码/锁/扩展/环境信息见 [JSON 证据](hybrid-step-S06-2026-12-02.json)。

## CI、限制与后续

[固定实现的 CI](https://github.com/XunAn523/Xun-Trade-platform/actions/runs/46865014741)：
Windows、Ubuntu、ASan/UBSan 与 TSan 四个作业全部 success；新旧套件、构建和隔离 wheel 检查通过。
本机 WSL 额外 20 秒探测超时，未重启用户 WSL 或终止其他服务；S05 的本地安装最终也在 300 秒超时。
Linux 验证使用上述远端 CI，不冒充本机执行。

此步没有接通真实 EMT 会话、Consumer 执行桥生产路由或 mmap worker；旧入口仍按原合同运行。
注入的执行权提供器必须对接实际 fence/guard/OMS 预留，测试恒真提供器不能作为生产实现。
PG、真实 SDK、生产性能与掉电等级保持待补验。

下一步 S07 完成故障点进程终止、保守恢复、有界核对、关闭重试和所有权交接。
回退仅移除新组合的显式调用并保持默认关闭，不在活跃写者上更换队列。
