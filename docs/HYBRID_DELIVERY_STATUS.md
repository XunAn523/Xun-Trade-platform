# 混合式方案 A 代码与预验收交付状态

日期：2026-12-02。分支 `main`，远端 `git@github.com:XunAn523/Xun-Trade-platform.git`。
本轮按 S00–S10 顺序完成代码、对应测试和证据提交，并逐步 push；各报告记录实际被测实现 SHA，报告本身使用独立提交。
**这是已落地的代码交付；生产验收未通过。** S10 的本地延迟门槛未达标，真实依赖与目标环境尚需补验。

## 步骤与报告

| 步骤报告 | 代码/工具交付 | 实现提交 | 预验收结论 |
| --- | --- | --- | --- |
| [S00](benchmarks/hybrid-step-S00-2026-12-02.md) | 基线、开放环到达及阻塞时间测量 | `392fdfe` | 本地双平台基线通过；生产目标待定 |
| [S01](benchmarks/hybrid-step-S01-2026-12-02.md) | 批提交条数/记录数/字节原子准入 | `c1daee0` | 组件预验收通过 |
| [S02](benchmarks/hybrid-step-S02-2026-12-02.md) | 超时、写者故障、额度与关闭恢复 | `a1f4d04` | 组件预验收通过 |
| [S03](benchmarks/hybrid-step-S03-2026-12-02.md) | 锁定 rigtorp 与 C++20 双向 SPSC | `8dc90da` | 原生、双平台及 Sanitizer 通过 |
| [S04](benchmarks/hybrid-step-S04-2026-12-02.md) | Python 绑定、固定日志写者和文件兼容端口 | `6eb9266 / b4c2daa` | 组件与跨语言预验收通过 |
| [S05](benchmarks/hybrid-step-S05-2026-12-02.md) | 三层队列对照、sdist/wheel 与 CI | `528eb68` | 功能/分发通过；稳定性能收益未证明 |
| [S06](benchmarks/hybrid-step-S06-2026-12-02.md) | 唯一 owner、持久化屏障与执行权复核 | `7d77f40` | 显式文件+模拟 SDK 组件通过 |
| [S07](benchmarks/hybrid-step-S07-2026-12-02.md) | 生命周期、故障恢复与有界核对 | `e06f537 / f957804` | 组件通过；现场执行权/故障等级待补验 |
| [S08](benchmarks/hybrid-step-S08-2026-12-02.md) | 1/2/4 固定 spawn 文件分片与原始额度 | `cfcbafc / e368555` | 组件通过；生产接入/性能待补验 |
| [S09](benchmarks/hybrid-step-S09-2026-12-02.md) | owner/写者剖析及 C++20 迁移判定 | `cbbe921` | 有证据地不实施新增迁移；没有虚报影子对照通过 |
| [S10](benchmarks/hybrid-step-S10-2026-12-02.md) | 查询/快照/归档混合负载、资源与回退 | `5e29a07 / c393455` | 功能/短轮资源通过；本地性能未通过、生产未通过 |

完整 SHA、测试命令、全部轮次、跳过原因、修正和失败证据在各步 Markdown/JSON 中。
实现/报告均按顺序提交并推送，不能把前一步历史测试数字作为下一步的新证据。
S09 的“不实施”是实施清单明确允许的剖析结论：没有稳定完整链路收益证据，不增加未经证明的原生迁移。

## 当前代码边界

- 日志请求与确认采用 C++20 双向 SPSC，预分配载荷池、固定 owner/写者和有界在途额度；Python 固定写者沿用 FileJournal 格式及 fsync。
- 回报入口保留 C11 MPSC ring，补齐关闭拒绝与已接收回报排空；计算池保留 C++20 有界 MPMC 锁队列。
- 显式文件 owner 与固定 spawn 账户分片已实现，默认关闭。进程间使用 socket；回复取走后才归还原始额度。
- 不确定提交/SDK 结果进入核对；不自动重发、重启、换代或重新授予执行权。原 UDS/mmap 配置保持各自合同。
- 归档总额度覆盖排队与写入中，并限制身份字节；查询/快照/归档在独立后台进程进行混合负载验证。

接口和配置见[原生日志通道](NATIVE_JOURNAL_CHANNEL.md)、[异步文件执行](ASYNC_FILE_DISPATCH.md)、
[固定文件分片](ACCOUNT_SHARDS_V1.md)和[发布预验收配置](HYBRID_RELEASE_QUALIFICATION.md)。
代码修改清单见[实施计划](HYBRID_IMPLEMENTATION_PLAN.md)，判定要求见[逐步验收](HYBRID_STEP_ACCEPTANCE.md)。

## 最新实测

被测实现 `c3934557400d2233cf27fd72704fd4f5b904ae11`：本地发布套件 90 通过，分片套件 133 通过 / 9 跳过。
[实现 CI](https://github.com/XunAn523/Xun-Trade-platform/actions/runs/46886748435) 的 Windows、Ubuntu、ASan/UBSan、TSan 四项成功，
两平台隔离 wheel 成功；Linux 专用环境及真实 PG 跳过项仍未计入通过。

修正版六轮各 60 秒：1440 单全部完成，22 单超过预先定档的 5 秒本地门槛，最大 7.371 秒。
采样峰值 RSS 199.08 MiB、OS 线程 27，原始额度和日志数量可核对、正常关停。
初版另外 1440 单中的 2 个迟到样本同样保留。CI 短轮通过不等于该性能门槛通过。
实际旧 S07 wheel 完成只读格式交接，尚未实施生产重新接管交易。

## 后续仍需验收

1. 目标 CPU/磁盘的分阶段时延与系统追踪，定位秒级长尾，保持原门槛复跑；再评估有界就绪索引等 S09 候选。
2. 真实 SDK、资金执行权、公共接入回复和完整读面集成、隔离 PostgreSQL、专用 Linux owner 单元。
3. 生产 SLA、峰值负载、拒绝预算、长稳持续时间和主机故障持久化等级；完成目标环境关闭/恢复/回退演练。

上述缺项与 S10 性能失败关闭前，保持新增组合默认关闭，不宣称已经达到生产高并发低延迟目标。
