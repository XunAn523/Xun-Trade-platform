# 混合式方案 A 逐步验收文档

本文件对应[代码修改实施清单](HYBRID_IMPLEMENTATION_PLAN.md)的 S00 至 S10，
以[架构优化方案](LOW_LATENCY_OPTIMIZATION.md)为合同依据。日期为 2026 年 12 月 2 日，
核对基线为 `1214c8519fdc01b3debfb86477a4fc73518c2601`。
当前 S00 已完成本地预验收，见 [S00 报告](benchmarks/hybrid-step-S00-2026-12-02.md)。S01 已通过本地预验收，见 [S01 报告](benchmarks/hybrid-step-S01-2026-12-02.md)；S02 已通过本地预验收，见 [S02 报告](benchmarks/hybrid-step-S02-2026-12-02.md)；S03 已通过本地预验收，见 [S03 报告](benchmarks/hybrid-step-S03-2026-12-02.md)；S04 已通过本地组件预验收，见 [S04 报告](benchmarks/hybrid-step-S04-2026-12-02.md)；S05 已通过两平台 CI 和组件预验收，性能未验收，见 [S05 报告](benchmarks/hybrid-step-S05-2026-12-02.md)；S06 显式文件组合已通过组件预验收，见 [S06 报告](benchmarks/hybrid-step-S06-2026-12-02.md)；S07 故障恢复与生命周期已通过组件预验收，见 [S07 报告](benchmarks/hybrid-step-S07-2026-12-02.md)；S08 固定文件分片已通过组件预验收，见 [S08 报告](benchmarks/hybrid-step-S08-2026-12-02.md)；S09 经剖析决定当前不实施新增 C++ 迁移，见 [S09 报告](benchmarks/hybrid-step-S09-2026-12-02.md)；S10 待执行；后续计划名称不表示已实现或验收。

## 验收状态与共同规则

每步记录 `未执行 / 进行中 / 通过 / 未通过 / 待补验 / 不实施`。
只有 S09 可凭热点剖析结论记为“不实施”；其余步骤不得用不适用绕过必需合同。
同一步分别记录本地功能、两平台构建、性能、恢复和外部集成状态，部分通过不能汇总为全部通过。

| 类别 | 统一通过条件 |
| --- | --- |
| 正确性 | 无重复 SDK 副作用、跨账户串用、未确认先执行、悬空引用、额度泄漏或恢复差异 |
| 容量 | 描述符、记录数、字节和控制状态有界；`P + Q + W + C <= I`，确认有效容量至少为 `I` |
| 结局 | 正常收尾逐请求可核对；进程崩溃后按持久化事实核对，不要求内存确认在崩溃后保留 |
| 性能 | 相同持久化等级、负载和拒绝上限；达到预先定档的延迟、CPU/RSS 及持续时间要求 |
| 测试证据 | 所有必需节点执行且通过；失败、超时、收集错误和未分类 skip 均阻止本范围通过 |
| 依赖环境 | 原生实现实际加载；Windows 不支持的 Linux 回报路径逐节点记为待 Linux 补验 |

故障测试中预期的拒绝、封禁或待核对是被断言的正确行为，不自动算测试失败；
但仍未解释的业务结局不能算成功完成。容量测试使用
`offered = rejected + completed + failed + unresolved`，要求收尾后 `unresolved = 0`；
故障演练允许预期的待核对状态，必须列明身份、证据和后续处置，不能沿用正常负载的完成口径。

## 当前可执行命令

以下命令来自当前 CI 和工具接口，从仓库根目录运行。先具备 CPython 3.10、CMake 3.25+ 和对应 C++20 编译器。
`uv sync` 会构建本地扩展；已有环境可直接运行后续命令。原生产数据目录不能用作测试输出。

```bash
python -m pip install uv==0.13.9
uv sync --locked --extra ci --python 3.10
uv run --locked --extra ci cmake -S . -B build/cmake -DCMAKE_BUILD_TYPE=Release -DXUNTRADE_BUILD_PYTHON=ON -DPython3_FIND_STRATEGY=LOCATION
uv run --locked --extra ci cmake --build build/cmake --config Release
uv run --locked --extra ci ctest --test-dir build/cmake -C Release --output-on-failure
uv run --locked --extra ci python -m xuntrade_omsems self-check --require-native
uv run --locked --extra ci python -m tools.quality.run_acceptance --suite native_core --output-dir build/acceptance/native_core
uv run --locked --extra ci python -m tools.quality.run_acceptance --suite python_reference --output-dir build/acceptance/python_reference
uv run --locked --extra ci python -m tools.quality.wheel_smoke --output-dir build/acceptance/wheel
uv run --locked --extra ci python -m ruff check .
uv run --locked --extra ci python tools/quality/check_tradecore_boundary.py
uv run --locked --extra ci python tools/quality/check_type_ignore_reasons.py
uv run --locked --extra ci python tools/quality/check_sensitive_content.py
```

这些命令只覆盖当前已登记测试，新增测试必须随实现加入套件。开发中可对本步新增文件做定向 pytest，
正式证据使用有超时和 skip 分类的统一运行器。运行器产生 `summary.json`、每个运行目录中的
`results.json`、`pytest.log` 等产物；保存实际输出路径，不能复用旧结果冒充本次执行。

现有容量命令如下。先将示例目录替换成测试磁盘上的已存在隔离目录；固定代码提交，默认不允许 dirty 基准。
以下 100 ms 是既有实验阈值，不是生产 SLA。

```bash
uv run --locked --extra ci python -m tools.benchmarks.capacity_baseline --rates 25 50 100 200 --orders 500 --repeats 3 --deadline-ms 100 --journal-root /path/to/journal-test --output-dir build/capacity-plan-baseline
uv run --locked --extra ci python -m tools.benchmarks.capacity_baseline --rates 200 --orders 500 --repeats 3 --capacity 4 --broker-delay-us 1000 --deadline-ms 100 --journal-root /path/to/journal-test --output-dir build/capacity-plan-overload
```

现有容量工具只证明其 `FileJournal`/模拟 broker 组合。不能将上面命令的通过作为 SPSC、真实 SDK 或多 owner 已验收。

## 已登记验收与测量入口

下表入口均已提供代码；执行结果与限制按各步报告记录。批提交接口见 [批提交合同](GROUP_COMMIT_CONTRACT.md)，混合负载配置见 [发布预验收](HYBRID_RELEASE_QUALIFICATION.md)。

| 新增入口 | 加入时间 | 作用 |
| --- | --- | --- |
| `hybrid_journal` 验收套件（已登记） | S04 完成登记，S05 完成 CI 接入 | 通道、绑定、写者；S06/S07 继续追加集成与恢复测试 |
| `tools.benchmarks.journal_channel` | S05 | 锁队列/SPSC、纯原生/跨语言/含日志的同契约对照 |
| `tools.benchmarks.group_commit_baseline`（已实现） | S01 | 与现有逐笔基线区分，提供多个受限提交者 |
| `hybrid_shards`、`tools.benchmarks.account_shards` | S08 | 1/2/4 分片、热点账户、IPC 和资源守恒 |
| `hybrid_release`、`tools.benchmarks.hybrid_mixed_load` | S10 | 交易、查询、归档和快照混合负载 |

TSan 与 ASan/UBSan 使用独立构建目录；由 S03/S05 提交目标编译器的实际运行脚本。
sanitizer 报告无未解释告警才能通过；检测器未覆盖的原子协议仍需交错/故障测试，不能把无报告视为证明。

## S00 基线与入口定档

**测试入口：** 现有 `native_core`、`python_reference` 和容量工具；重点核对
[离线链路测试](../tests/test_offline_pipeline.py)、[容量测试](../tests/test_capacity_baseline.py)。

| 编号 | 场景与操作 | 必须观察到的结果 |
| --- | --- | --- |
| S00-01 | 枚举实际入口和线程，检查基准组成 | FileJournal/GroupCommit/mmap、模拟/真实 SDK、owner 数分别标记 |
| S00-02 | 同配置至少三轮正常与过载测量 | 逐轮原始数据保留，结局守恒，不遗漏拒绝或排空阶段 |
| S00-03 | 对迟到发生器和慢 broker 注入延迟 | 计划到达延迟仍被计入；发生器不能达标时不报告稳定容量 |
| S00-04 | 记录编译器、扩展哈希、锁文件和硬件 | 可从固定提交复现；空缺的生产 SLA 明确标为待定 |

**交付与通过：** 入口清单、实验配置和基线报告完整；性能结论严格限定在已测组合。现场条件不足不阻塞离线合同验证。

## S01 批提交准入与容量记账

**测试入口：** 扩展[日志测试](../tests/test_journal.py)，新增 `tests/test_group_commit_capacity.py` 并登记套件。

| 编号 | 场景与操作 | 必须观察到的结果 |
| --- | --- | --- |
| S01-01 | 零/负数/超界配置、单条超大、整批超额 | 明确拒绝；该请求无日志写入、无遗留额度 |
| S01-02 | 多调用者同时争抢最后额度 | 只有容量允许的整批请求成功；无部分入队 |
| S01-03 | 暂停刷盘或结果交付，继续提交 | 排队、正在写入、直写与未交付结果共同受限 |
| S01-04 | 在预留后构造对象失败；混合直接写与后台提交 | 每笔额度只回收一次，总量从不超过配置 |

**交付与通过：** 记录数、字节、请求数三个维度的最大值和最终值；所有正常收尾资源归零，保留的业务预留不误计为泄漏。

## S02 等待期限与关闭排空

**测试入口：** 新增 `tests/test_group_commit_lifecycle.py`；使用可阻塞、部分写入和同步失败的注入 sink。

| 编号 | 场景与操作 | 必须观察到的结果 |
| --- | --- | --- |
| S02-01 | 调用方先超时，随后放行同步 | 超时不是未写入；后台只提交一次，资源在真实完成后回收 |
| S02-02 | 部分写入/同步异常/工作线程异常，批次中首条先失败 | 等待者有可诊断结局；其余已准入记录继续收尾，未确认请求不具备 SDK 执行条件 |
| S02-03 | 连续新请求到达合并窗口 | 不重置最早截止时间，普通记录不无限饥饿 |
| S02-04 | 写者挂起时关闭，再恢复并重试关闭 | 首次不伪成功、不释放所有权；随后完成排空，无死锁 |

**交付与通过：** 超时、后台完成、文件有效前缀和关闭结果可按请求关联；现有同步 API 成功返回时恢复可见对应记录。

## S03 C++20 双向 SPSC 通道

**测试入口：** 拟新增 `native/tests/test_journal_channel.cpp`，注册 CTest；Windows MSVC 与 Linux GCC/Clang 验证。

| 编号 | 场景与操作 | 必须观察到的结果 |
| --- | --- | --- |
| S03-01 | 空/满队列、小容量、多次环绕、最大载荷 | 失败操作不转移所有权；成功消息无损坏、无重复、顺序正确 |
| S03-02 | 暂停请求消费者或完成消费者 | `P + Q + W + C <= I`，完成容量覆盖在途上限，不循环等待 |
| S03-03 | 第二生产者、错误线程、旧 generation、关闭后访问 | 明确拒绝错误用法；不破坏其他消息和在途记账 |
| S03-04 | 发布/唤醒/休眠交错与关闭竞争 | 无丢失唤醒、未发布载荷读取、提前释放；收尾成功后资源归零 |
| S03-05 | C++20 编译及独立 sanitizer 运行 | 原生目标标准一致，TSan/ASan/UBSan 无未解释问题 |

**交付与通过：** 依赖 SHA/哈希/许可证、两平台构建、逐用例结果及 sanitizer 日志齐全；此步不涉及真实交易。

## S04 Python 绑定与固定日志写者

**测试入口：** 新增 `tests/test_async_journal_channel.py`，使用真实临时文件与注入 sink。

| 编号 | 场景与操作 | 必须观察到的结果 |
| --- | --- | --- |
| S04-01 | 错误类型、超界字段、输入对象随后释放/变更 | 明确拒绝非法输入或保留独立快照；无悬空 Python 引用 |
| S04-02 | 一批多个记录与多个 journal 交错 | 每个描述符只绑定一个 journal；LSN 与确认范围正确，不跨日志解锁 |
| S04-03 | 比较旧 FileJournal 与新写者的相同逻辑输入 | 排除合法的时间/身份差异后记录与恢复状态一致，CRC/帧格式可被旧读取器识别 |
| S04-04 | 写者需要 GIL 时关闭；解释器正常退出 | 不持有所需 GIL 等待 join；不销毁活跃载荷和日志对象 |
| S04-05 | 通用模块包边界检查 | 仅兼容层导入 legacy 日志；无额外 GroupCommit 后台队列 |

**交付与通过：** 固定写者线程证据、跨语言合同、文件恢复比对和关闭测试；整批内存发布不得被声称为磁盘事务。

## S05 对照基准与构建交付

**测试入口：** 待新增通道基准、`hybrid_journal` 套件，以及增强后的现有 `wheel_smoke`。

| 编号 | 场景与操作 | 必须观察到的结果 |
| --- | --- | --- |
| S05-01 | 同容量锁队列/SPSC，在相同唤醒策略下比较 | 报告全部轮次、P50/P95/P99/P99.9、样本数及 CPU/拒绝率 |
| S05-02 | 分别测试纯 C++、Python 边界、真实同步日志 | 不把微基准收益作为端到端收益；同步等级保持一致 |
| S05-03 | 构建 sdist/wheel，在隔离环境导入运行 | 包含锁定头文件与许可证；无源码路径依赖、无运行时编译兜底 |
| S05-04 | 两平台 CI、Linux sanitizer、套件目录审计 | 新增测试均登记，缺少必要原生实现不能以 fallback 通过 |

**交付与通过：** 打包和正确性先通过；性能是否达标另列结论。S06 可继续集成验证，但未达到预定收益不能生产启用。

## S06 owner 状态推进与执行屏障

**测试入口：** 新增 `tests/test_async_journal_dispatch.py`，回归
[Gateway](../tests/test_gateway.py)、[执行桥](../tests/test_consumer_execution_runtime_v1.py)、
[调度器](../tests/test_execution_scheduler.py)及[账户 fence](../tests/test_account_ownership_fence.py)测试。

| 编号 | 场景与操作 | 必须观察到的结果 |
| --- | --- | --- |
| S06-01 | 扣住 CALL_STARTED 确认，再逐个放行 | 对应命令 native 调用在确认前为零；有效确认后且执行权有效才调用一次 |
| S06-02 | 重复/迟到/错误 journal 或 generation 确认 | 不重复推进，不触发别的命令，不复活已失效执行权 |
| S06-03 | 日志等待期间 fence/期限/kill switch 改变 | 进入 SDK 前重新判断；条件失效则停止该执行 |
| S06-04 | 回报早于 SDK 返回、重复回报、新单洪峰加撤单 | 正确关联与幂等；回报/撤单预算有效，只有 owner 发布日志 |
| S06-05 | 模拟慢计算与慢 SDK；检查默认入口 | 队列年龄与单轮预算可观测；默认 UDS/mmap 行为未被隐式改变 |

**交付与通过：** 每个实际组合具备入口/线程/确认时序证据。缺失某入口适配时只通过已验证组合，不宣称全项目替换完成。

## S07 故障恢复与生命周期收口

**测试入口：** 新增 `tests/test_async_journal_recovery.py`、`tests/test_hybrid_journal_lifecycle.py`，
结合既有[生命周期测试](../tests/test_runtime_lifecycle.py)和[故障监督测试](../tests/test_runtime_fault_supervisor.py)。

| 编号 | 场景与操作 | 必须观察到的结果 |
| --- | --- | --- |
| S07-01 | 在发布前后、部分写、同步后确认前分别终止测试子进程 | 恢复识别有效前缀；未知结局进入核对，不自动重新下单 |
| S07-02 | SDK 进入后进程退出、回报日志失败 | 已发生的副作用不能被“日志失败”撤销；保留保守未决状态 |
| S07-03 | 未决核对表到上限，随后恢复核对 | 停止受影响准入，资金预留不随传输额度回收而释放 |
| S07-04 | 写者不退出、关闭重试、旧版本回退 | 无双写者；旧版本只能读取兼容格式，所有权交接有证据 |

**交付与通过：** 每个故障点给出预期与实际日志、业务状态、调用次数和资源状态；进程终止测试不能替代宿主机掉电验收。
测试只终止本轮隔离子进程，不操作用户服务或生产数据。

## S08 固定账户分片与端到端额度

**测试入口：** 新增 `tests/test_account_shard_composition.py`，回归
[多前端 owner IPC](../tests/test_owner_reactor_ipc.py)、[owner 进程](../tests/test_process_oms_owner.py)和
[已有多账户运行时](../tests/test_m5_multi_account_runtime.py)相关用例。

| 编号 | 场景与操作 | 必须观察到的结果 |
| --- | --- | --- |
| S08-01 | 相同负载分别运行 1/2/4 分片 | 每账户唯一 owner，日志身份独立，资源增加有整机上限 |
| S08-02 | 一个热点账户占满预算，其他账户持续提交 | 无资金/额度串用；其他分片达到定档服务要求 |
| S08-03 | 请求通过 IPC，回复交付持续受阻 | 原接入额度覆盖至回复交付，内核缓冲不形成无界业务容量 |
| S08-04 | owner/前端/通道故障，旧 epoch 回报到达 | 按已声明故障范围封禁；不自动重启或改投会话造成双执行 |

**交付与通过：** 路由、执行权、整机预算、热点与故障报告齐全；现有整拓扑封禁与新增独立分片隔离分别报告。

## S09 连续热路径迁移

**测试入口：** 实施前登记确切模块、新测试及影子工具；基准复用 S00 的相同输入和配置。

| 编号 | 场景与操作 | 必须观察到的结果 |
| --- | --- | --- |
| S09-01 | 剖析 CPU、分配、编码及阶段耗时 | 给出目标选择依据；无热点时提交不实施结论 |
| S09-02 | 相同正常/边界/溢出/错误输入跑 Python 与 C++20 | 输出、错误分类、事件顺序及恢复状态一致 |
| S09-03 | 影子实例随真实状态流运行 | 影子日志写入、资金预留及 SDK 副作用次数均为零 |
| S09-04 | 固定负载比较完整链路 | 收益覆盖转换和调度成本，不靠放宽持久化或提高拒绝率 |

**交付与通过：** 选择原生文件写者时增加部分写、轮转、CRC/LSN 和旧格式恢复用例；保持 MPSC 与 MPMC 锁队列选型。

## S10 查询隔离与发布验收

**测试入口：** 待新增混合负载驱动，回归[归档](../tests/test_journal_archive.py)、
[分段存储](../tests/test_segmented_archive.py)、[owner 读预算](../tests/test_owner_read_service_budget.py)等用例。

| 编号 | 场景与操作 | 必须观察到的结果 |
| --- | --- | --- |
| S10-01 | 交易叠加查询洪峰、快照、归档轮转 | 交易尾延迟和期限内完成率达标，后台资源不突破预算 |
| S10-02 | 预热后按定档持续时间运行稳态/突发 | 队列年龄不持续增长，线程/句柄/RSS 无无界增长 |
| S10-03 | 使用目标磁盘、CPU 拓扑和实际依赖环境 | 报告目标环境证据，不能用 WSL/Windows 组件结果替代现场 SDK |
| S10-04 | 排空、核对、切换、回退与恢复演练 | 唯一写者与格式兼容可证明，未决订单没有自动重发 |
| S10-05 | 对要求宿主机故障持久性的配置做隔离故障验收 | 已确认事实符合该配置保障；未测试时该等级保持待补验 |

**交付与通过：** 固定 wheel、配置、容量报告、补验清单和发布结论齐全；任何必需外部项待补验时不得标记生产验收通过。

## 每步验收记录模板

每步一个独立记录，建议存为 `docs/benchmarks/hybrid-step-SXX-YYYY-MM-DD.md`。
这是待创建的记录命名约定；原始数据保存在本轮独立 `build/acceptance/` 子目录或受控归档。

| 字段 | 必填内容 |
| --- | --- |
| 步骤、范围与结论 | S 编号，测试的是哪些入口，状态及未通过原因 |
| 源码与产物 | 完整 commit、dirty 状态、依赖锁/上游/扩展/wheel 哈希 |
| 环境与配置 | OS、Python/编译器、CPU/磁盘、队列/在途/批提交/唤醒参数、持久化等级 |
| 用例结果 | 本步每个编号对应的测试节点、命令、退出码、预期与实际结果 |
| 性能数据 | 所有轮次、样本数、分位数、发压迟到、拒绝率、期限内完成率和资源占用 |
| 故障与恢复 | 注入点、日志前缀、未决结局、native 调用次数、最终额度与所有权 |
| 原始证据 | 实际文件或归档位置、内容哈希、CI 链接；不得只写“测试通过” |
| 跳过与补验 | 精确节点、原因、所需环境、补验步骤；未分类 skip 数为零 |
| 提交核验 | 实现提交与证据提交、远端分支及对应 SHA；不能用文档提交替代被测代码提交 |

开发期 dirty 结果可以用于诊断，正式通过记录必须能关联干净的被测源码及实际构建产物。
本轮失败样本保留，修复后另开运行记录，不覆盖旧数据。各阶段分位数不相加，短轮样本不能推导生产 P99.9 保证。

## 完成检查表

- [ ] 本步代码与新增测试已登记，拟新增路径已更新为真实路径。
- [ ] 每个验收编号均有结果；未执行和待补验项显式列出。
- [ ] 正确性、资源、恢复和性能分别给出结论，未将历史结果移作新实现证据。
- [ ] 新增工具有可运行的帮助和命令，实际参数与记录一致。
- [ ] 代码、文档及验收摘要已提交推送，远端 SHA 已核验。
- [ ] 满足本范围通过条件后才更新步骤状态并启用下一运行组合。
