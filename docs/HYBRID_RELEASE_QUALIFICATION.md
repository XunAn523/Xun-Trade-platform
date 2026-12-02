# 混合式方案 A 发布预验收配置

本文件定义本地可执行的功能/资源预验收。生产发布需要另行完成真实 SDK、资金执行权、
公共接入回复、隔离 PostgreSQL、目标 CPU/磁盘和持久化故障等级验收，缺项时结论保持待补验。
新增文件 owner 与固定分片默认关闭；本轮不改变默认 UDS/mmap 路由。
当前实测见 [S10 报告](benchmarks/hybrid-step-S10-2026-12-02.md)：功能/短轮资源通过，六轮测量中 22/1440 单超过 5000 ms 门槛，本地性能未通过。

## 固定实验配置

| 项目 | 预先配置的值/上限 |
| --- | --- |
| 交易 | 2 个独立资金域；每账户 2 单/s，以 4 单突发发出；每轮 60 秒 |
| 预热/历史 | 每账户 4 单预热，不计入测量；历史上限 512 新单+16 撤单 |
| 重复 | 对照/混合各 3 轮，第二轮交换执行顺序，保留全部结果 |
| 原始额度 | 每账户 I=16；回复由调用方取走后才释放；超额拒绝不重试 |
| 文件日志 | 每单 2 条命令+1 条回报；使用既有逐次 fsync，不降低持久化 |
| 本地期限门槛 | 从计划到达到回复交付 ≤5000 ms；只是资格测试门槛，不是生产 SLA |
| 交易进程 | 每 owner 一个进程、一个固定写者；通道 slot=1024 字节；不启动计算 worker |
| 后台进程 | 独立 spawn 进程，最多 64 个合成历史订单，真实 mmap fact journal、SQLite 投影、分页及快照 |
| 查询 | 每轮固定 8 组 lookup/event page/版本页/冻结页，分页最多 16 条，不向交易 owner 查询全历史 |
| 快照 | 最多 4 个冻结快照，旧版本页保持不变；每 pin 私有保留预算 32 KiB |
| 归档 | capacity=64（包含正在写入），批量≤16，待处理身份字节≤128 KiB；每段≤32 条且≤64 KiB，最多4段 |
| 后台存储 | 投影数据库≤16 MiB、mmap 事实≤4 MiB；快照数量和行数固定；临时目录总量在测试中检查 |
| 整机样本门槛 | RSS≤512 MiB，OS 线程≤64；包括控制器、直接子进程和可识别的 spawn tracker |
| 测量记录 | 每秒采样 RSS/CPU/线程/句柄或 FD/原始在途/最老待交付年龄，保存全部交易延迟与发压迟到 |
| 业务时钟 | 发压计划、期限、延迟和 owner 统一使用同机 `perf_counter_ns`；记录平台实现和分辨率 |

发压器按原定时刻补发已经到期的计划，不把延后发送伪装成低延迟；出现本地拒绝仍计 offered。
期限内完成率、拒绝/失败/未决、恢复记录数及资源门槛分别计算。
60 秒短轮只证明该配置期间的观测，不能替代生产长稳或内存无泄漏的长期结论。
CPU 和磁盘仍为共享主机资源，没有修改 affinity、NUMA、cgroup、Windows job 或系统定时器。

后台数据来自独立合成历史；当前 FileJournal 只保存身份摘要，不能被当成完整 OMS 投影输入。
混合实验实际执行查询、快照和归档，证明组件之间的进程/GIL 隔离与同机干扰情况；
它不证明新文件组合已经接通生产公共读面。原 `ProcessOrderProjector` 与读服务预算另跑现有回归。

## 归档准入修正

`AsyncFileJournalArchive.capacity` 现为排队+写入中共同的记录上限，
新增 `maximum_pending_identity_bytes`，默认 4 MiB；编码前限制字段长度，身份体延用 FileJournal 的 4096 字节上限。
身份字节指 UTF-8 字段+64字节十六进制哈希；对象开销由条数限制，不等于 RSS 上限。
不可编码、超额或错误身份提示立即返回 False，不送入写者使其故障。

新增状态项 `pending_records/pending_identity_bytes/writing_records` 及两项峰值。
`offered` 包含关闭后拒绝，正常/失败收尾后满足 `offered = persisted + failed + rejected`。
等待写盘的批次不能提前回收额度；写者失败封禁新提示，一次结算所有已接受副本并清理队列，不自动重试未知批次。
原权威事实仍由交易日志保存，归档失败或超额不能改变 SDK 调用结果或回报确认。
关闭超时保留写者与存储所有权，允许重试收尾。

## 可执行命令

```powershell
uv sync --locked --extra ci
uv run --locked --extra ci python -m tools.quality.run_acceptance --suite hybrid_release --output-dir build/acceptance/S10/windows
uv run --locked --extra ci python -m tools.quality.wheel_smoke --output-dir build/acceptance/S10/wheel-windows
uv run --locked --extra ci python -m tools.benchmarks.hybrid_rollback --baseline-report build/acceptance/S07/wheel-windows/wheel-report.json --output build/acceptance/S10/rollback.json
uv run --locked --extra ci python -m tools.benchmarks.hybrid_mixed_load --seconds 60 --shards 2 --rate 2 --burst 4 --repeats 3 --output build/acceptance/S10/mixed.json
```

每次正式运行使用干净提交和新输出目录。旧 wheel 演练需要保留的旧安装环境、wheel 及其 report；
工具核对 wheel 哈希、旧读取器源码哈希与实际安装前缀，不允许用当前 checkout 冒充旧版本。
构建器从 sdist 制作 wheel，在隔离环境以 `-I` 运行，验证原生 C++20、SPSC、回报关闭、文件收尾、归档预算与默认关闭分片。

## 排空、恢复和回退

1. 停止新准入，交付所有结果（包括 UNKNOWN）；不能因为连接丢失就重试下单。
2. 停止回报生产者，owner 排空日志和回报，join 写者后关闭 sink，最后释放稳定资金域 lease。
3. 读取兼容文件并记录 CRC/LSN/记录数与文件哈希；新读取器保守将已进入 SDK 的事实归入核对。
4. 使用已核验的旧 wheel 做只读格式检查；本轮回退演练不启动旧版本 SDK、不授予新的交易执行权。
5. 后续恢复交易必须独立核对账户、会话、epoch、未决订单、资金预留和所有权交接；当前工具不提供自动换代或重发。

版本/格式 handoff 与真实生产回退是两个验收范围。相同主机的进程退出测试也不等于宿主机掉电、
存储控制器缓存失效或跨主机脑裂验收。任何必需外部项未完成，发布状态不得写为生产通过。
