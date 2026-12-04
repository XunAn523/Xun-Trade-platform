# OMS 快照隔离、消费等待与 flush 追踪验收

EMS 热路径 P99.9/max 的逐笔分解见 [2026-12-04 尾部核查](ems-hot-tails-2026-12-04.md)；该报告重新分析本文原始样本，不是新一轮延时测试。

三步代码已完成。新增快照进程独立重建查询投影，主 OMS 不构造或写快照；有积压时继续批量消费，空闲时使用原生自适应等待；WAL 诊断可区分批次排队、各阶段墙钟及线程 CPU 时间。

## 交付与功能验收

| 步骤 | 提交 | 验收 |
| --- | --- | --- |
| 快照进程隔离 | `a9660af` | 阻塞快照写入时 32 单仍执行，OMS/WAL 推进至 65；杀掉快照后 OMS 继续处理，恢复不重复调用 SDK；快照磁盘异常独立报警 |
| 有积压即消费、空闲自适应等待 | `6e06796` | live/durable 有工作时立即返回；暂停、停止、所有权及关闭检查通过；Windows 本机运行模式为高分辨率 timer |
| flush 墙钟 / CPU 与批次排队追踪 | `951246f` | WAL 五段计时及 CPU 配对、批次前等待分解、原有持久化故障测试通过 |
| 五进程基准和查询滞后统计 | `263dd22` | 记录主 OMS 与查询投影的不同水位；关停须验证查询前缀也已追平 |

最终代码状态下双通道 Python 回归 72 项、原生 CTest 10 项通过；后续基准统计改动的 10 项专项测试通过。Ruff、边界和敏感内容检查通过。
[代码 CI](https://github.com/XunAn523/Xun-Trade-platform/actions/runs/47089800579)的四个任务全部通过：Windows/Linux 回归和打包、ASan/UBSan、TSan。
[验收摘要](oms-cold-optimized-2026-12-03/acceptance.json)记录提交号和验证结果。
实现与接口说明见[优化文档](../OMS_COLD_PATH_OPTIMIZATION.md)。共享 RAM ABI 现在为 5，必须全进程一起升级；持久化格式仍为 v2。

## 同档负载复测

从干净提交 `263dd22` 开始，使用同一 Windows 开发机、离线 SDK、未锁页配置。
每轮预热 256 单后测量 10,000 单，2,000 单/秒；三个 trace off/on 对照共 6 轮、60,000 单，另有三个细分诊断轮次、30,000 单。
没有调主机亲和性、优先级或全局计时分辨率；所有轮次均保留，9 轮无拒绝、过期、未知、入口满、回报丢失或采样溢出。

每轮最终 SDK 调用 10,256 次，published/captured/durable/OMS/snapshot_written 均为 30,769；风险账、现金账、查询状态与 WAL CRC/身份/连续序号全部核对通过。

下表合并三轮开启 trace 的原始样本，30,000 条命令/回报、90,000 条事实；预热另列，不参与分位数。

| 链路 | 单位 | P50 | P99 | P99.9 | max |
| --- | --- | ---: | ---: | ---: | ---: |
| 命令→SDK | μs | 0.7 | 8.1 | 119.7 | 487.0 |
| SDK 调用（离线桩） | μs | 0.1 | 0.6 | 1.0 | 21.3 |
| 回报→策略 | μs | 0.6 | 2.6 | 8.2 | 190.4 |
| 事实→OMS | ms | 0.3406 | **0.7537** | 3.7095 | **8.9369** |
| 事实→durable | ms | 10.5957 | **75.9284** | 123.8680 | **138.8682** |

历史同档基线中，事实→OMS P99 / max 为 8,651.549 / 8,689.379 ms；本轮为 0.754 / 8.937 ms。
事实→durable P99 / max 由历史 3,493.031 / 3,643.031 ms 变为本轮 75.928 / 138.868 ms。
这不是同时期隔离环境下的因果 A/B：本次存储等待明显短于历史部分轮次，不能把全部差异归功于快照隔离或等待策略，也不能宣布秒级 flush 已被根治。
快照停顿不再阻塞消费的因果证据来自可控阻塞、进程故障和恢复测试。

## 查询文件的滞后单独报告

查询文件现在是独立的 `durable_prefix` 投影，`oms_applied_seq` 表示文件自身的前缀；当前主 OMS 水位见 `query_status.current_oms_seq`。
事实已应用到 OMS，不代表它已出现在查询 JSON 中。文件发布周期、投影重放和磁盘等待仍可能让查询落后。

| 轮次 | 主 OMS 滞后事件峰值（采样） | 查询快照滞后事件峰值（采样） |
| --- | ---: | ---: |
| r2000-n1-trace0 | 6 | 3,594 |
| r2000-n1-trace1 | 6 | 3,024 |
| r2000-n2-trace1 | 3 | 2,661 |
| r2000-n2-trace0 | 3 | 2,793 |
| r2000-n3-trace0 | 5 | 2,469 |
| r2000-n3-trace1 | 6 | 2,652 |

采样间隔 100 ms，因此上表不是所有瞬间的精确最大值；事件数不能直接当作每笔订单的查询延时。完整关停时两种水位均已追平。

## flush 与等待细分结果

细分诊断有额外计时开销，和上面的 trace off/on 性能轮次分开保存。

| 阶段 | 第 1 轮 max（ms） | 第 2 轮 max（ms） | 第 3 轮 max（ms） |
| --- | ---: | ---: | ---: |
| WAL 数据 flush | 10.939 | 2.023 | 5.455 |
| WAL 提交标记 flush | 1.024 | 1.737 | 2.689 |
| OMS 原生空闲等待 | 10.259 | 1.571 | 1.974 |
| 快照完整构造和输出（独立进程） | 95.654 | 104.412 | 94.950 |
| 快照 fsync（独立进程） | 2.378 | 2.185 | 2.517 |

三轮原生空闲等待 P50 为 0.539–0.540 ms，P99 为 0.845–0.897 ms；替代了之前 Python sleep 常见的数毫秒到约 16 ms 等待。
仍观察到一次 10.259 ms 最大等待，说明高分辨率 timer 和请求 1 ms 上限不能保证线程在 1 ms 内获得运行机会。
本轮使用模式=1；高分辨率 timer 语义见 [Microsoft 文档](https://learn.microsoft.com/windows/win32/api/synchapi/nf-synchapi-createwaitabletimerexw)。

第 1 轮最慢 WAL 批次的第一条事实（seq=770）到 durable 为 30.130 ms：

- 事实发布→最终编码开始：28.298 ms。
- 最终编码开始→durable：1.832 ms，其中编码 0.684 ms、数据 flush 0.594 ms、标记 flush 0.500 ms。

这说明该批次主要等待发生在最终处理前，不能把 30 ms 全部算成 flush。本次没有修改 WAL 的 `step()` 空闲轮询与批次等待策略；该部分是后续值得继续单独优化的位置。
Windows 当前 CPU 计数粒度下，这些短 flush 的线程 CPU 增量多为 0；不能据此证明它们绝对不消耗 CPU，或把墙钟时间全归因于设备等待。
新的追踪保留了 CPU 原始值及非 CPU 时间估计，可在下一次较长 flush 出现时区分计算与等待；确定到驱动/设备仍需要 OS I/O 和调度跟踪。

OMS 的 WAL 补读仍在主消费进程，当前没有将所有恢复读取都搬走。本次完成的是用户指定的快照隔离、消费等待和 flush 追踪。

## 当前资源成本

开启 trace 的三轮 CPU 使用率中位数与 RSS 采样峰值最大值如下；CPU 的 100% 为一个逻辑核。

| 进程 | CPU（单核 %） | RSS 峰值（MiB） |
| --- | ---: | ---: |
| EMS owner | 99.23 | 66.45 |
| RAM capture | 99.69 | 48.29 |
| WAL | 4.01 | 47.11 |
| OMS consumer | 27.43 | 41.57 |
| snapshot | 32.92 | 48.93 |
| driver / monitor | 127.31 | 127.16 |

全部六轮的进程 RSS 合计采样峰值最大约 377.95 MiB，共享映射被重复计算，不能视为唯一物理内存。
增加了独立查询投影的 CPU、内存和 WAL 读取成本；各轮排空时长不同，不应把资源百分比直接当作与旧架构的严格开销 A/B。

## 可复现证据

- [六轮基准报告](oms-cold-optimized-2026-12-03/baseline/report.json)及同目录各轮 `raw.json.gz`。
- [三轮 flush 诊断报告](oms-cold-optimized-2026-12-03/probe/report.json)及各轮原始 trace、`wal/oms-probe.json.gz`、`wal/snapshot-probe.json.gz`。
- 所有压缩文件按报告中 SHA256 复核；逐轮分位数、合并分位数及批次分解均重新计算并与报告一致。

```powershell
.\.venv\Scripts\python.exe -m tools.benchmarks.dual_channel_v2 --output build/benchmarks/v2-cold-optimized --orders 10000 --warmup 256 --rates 2000 --rounds 3
.\.venv\Scripts\python.exe -m tools.benchmarks.dual_channel_tail_probe --output build/benchmarks/v2-cold-optimized-probe --orders 10000 --rate 2000 --rounds 3
```
