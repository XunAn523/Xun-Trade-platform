# S05 对照基准与构建交付预验收

日期：2026-12-02。实现提交：`528eb687a02ebae327881ec3744e4c01916b4502`。
组件正确性、两平台 CI、发行包检查通过；**性能未验收，不能生产启用**。
完整逐轮统计、源码/扩展/锁文件/可执行文件哈希、测试节点和 CI 作业记录见
[机器可读证据](hybrid-step-S05-2026-12-02.json)。

## 修改与验收对应

| 编号 | 已执行证据 | 结论 |
| --- | --- | --- |
| S05-01 | 三层 × 两实现 × 两负载 × 三轮，36 轮，9216 个 offered；有效容量 16 | 全轮结局守恒，无 failed/unresolved；CPU/RSS/分位数/迟到/拒绝均保留 |
| S05-02 | C++ 64 字节消息双队列；Python codec+绑定；真实 FileJournal 每请求 fsync | 分层报告，不将微基准作为端到端收益 |
| S05-03 | Windows 本地从 sdist 构建 wheel、MIT 内容校验、`-I` 隔离安装、原生与文件往返 | 通过；Ubuntu CI 同一检查通过 |
| S05-04 | Windows/Ubuntu CI、独立 ASan/UBSan 与 TSan 作业、依赖哈希、套件目录审计 | 四个远端作业全部 success |

[CI 运行及四个作业](https://github.com/XunAn523/Xun-Trade-platform/actions/runs/46859578866)。
两平台 CI 覆盖 native_core、python_reference、新 hybrid_journal、CTest、sdist/wheel 和静态检查。
本地 Windows hybrid_journal 为 **47 passed / 1 POSIX skip**，WSL 为 **48 passed**；
两平台另有 10 boundary subtests。Windows/Linux CTest 各 **4/4**。
检测器使用独立构建目录和 `setarch -R` 进程设置，不改宿主机 sysctl。

## 实测性能的限制

固定请求数 256、容量 16、速率 100/s 与同一时刻有限突发（rate=0），每组 3 轮；
轮次交换两实现先后顺序。每轮原始统计位于 JSON 的 `windows-channel.json`，没有只取最快轮次。
计时器、CPU 数、存储路径和哈希在同一结果中。Windows 盘与 WSL/CI 盘不能直接横向比较。

| 100/s 正常目标组 | 锁队列完成/提供 | SPSC 完成/提供 | P99 范围：锁 / SPSC |
| --- | --- | --- | --- |
| 纯 C++ | 768/768 | 768/768 | 89.0–164.9 µs / 38.0–161.1 µs |
| Python 边界 | 768/768 | 768/768 | 30.765–30.941 ms / 30.670–31.352 ms |
| FileJournal | 709/768 | 696/768 | 30.453–1558.057 ms / 30.519–946.141 ms |

FileJournal 锁队列三轮拒绝 0/59/0，SPSC 为 0/39/33；100/s 不能作为稳定容量。
突发轮次 Python 两层均只接纳 16/256，其余明确拒绝；这只验证容量保护。
原生突发的拒绝数量也不相同，不能用成功样本延迟排名宣称同负载收益。
Python Windows 测量包含 Event、系统调度与发生器迟到；当前数据没有证明 SPSC 的完整链路净收益。
未事先定义生产 SLA、最大拒绝率与持续时间，因此本步没有性能上线结论。

P99.9 在每轮最多 256 个完成样本下接近最大值。队列存储分配计数只覆盖 C++ 队列分配，
不包括程序所有分配；Python 累计分配次数未测。RSS 为整个进程生命期峰值，
Python 的多轮结果不能当成独立单轮稳态内存。工具及复现命令见
[三层基准说明](../JOURNAL_CHANNEL_BENCHMARK.md)。

## 打包和环境记录

Windows wheel SHA-256：`8ecbdba309b7cc3516f9f89ddf9e56820b20ea6562ef6135295639f0669883a3`。
对应 sdist：`e607c729ba6b6f1fb4f436323263a7205e2163e78d6ca096406c493086be8cd6`。
wheel 来源为已校验的 sdist；验证解释器只从隔离 site-packages 加载扩展，CC/CXX 设置为不可用，
日志关闭后重新打开可恢复且在途为零。没有运行时编译兜底。

额外 WSL 本地 wheel 检查已完成 sdist/wheel 构建，但依赖安装未完成，随后新的 WSL 命令报
`Wsl/Service/0x8007274c`，所以**该项本地检查未通过**，Linux 本地性能矩阵未运行。
未重启 WSL 或终止其中用户服务。Ubuntu CI 的隔离 wheel 检查已独立成功，不把它写成本机 WSL 通过。
该环境异常不影响已完成的本地 Linux 套件和 CTest 记录，但限制本地可复现范围。

## 后续与回退

按 S05 合同可继续 S06 的默认关闭、模拟 SDK 集成验证；生产入口保持既有行为。
S06–S10 仍需执行屏障、故障恢复、账户分片和混合负载证据。
后续应在恢复可用的隔离 Linux 环境补齐本地性能矩阵和安装检查；真实 SDK、PG、宿主机掉电及生产 SLA 仍待补验。
回退本步只撤销基准/打包/CI 增量，不改变 S04 的日志通道或生产开关。
