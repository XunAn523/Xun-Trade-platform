# 混合式方案 A 代码修改实施清单

本清单把[架构优化方案](LOW_LATENCY_OPTIMIZATION.md)拆为 S00 至 S10 的代码交付步骤，
与[逐步验收文档](HYBRID_STEP_ACCEPTANCE.md)使用相同编号。编写日期为 2026 年 12 月 2 日，
核对基线为 `1214c8519fdc01b3debfb86477a4fc73518c2601`。
当前 S00 已完成本地预验收，见 [S00 报告](benchmarks/hybrid-step-S00-2026-12-02.md)。S01 已通过本地预验收，见 [S01 报告](benchmarks/hybrid-step-S01-2026-12-02.md)；S02 已通过本地预验收，见 [S02 报告](benchmarks/hybrid-step-S02-2026-12-02.md)；S03 已通过本地预验收，见 [S03 报告](benchmarks/hybrid-step-S03-2026-12-02.md)；S04 已通过本地组件预验收，见 [S04 报告](benchmarks/hybrid-step-S04-2026-12-02.md)；S05 已通过两平台 CI 和组件预验收，性能未验收，见 [S05 报告](benchmarks/hybrid-step-S05-2026-12-02.md)；S06 显式文件组合已通过组件预验收，见 [S06 报告](benchmarks/hybrid-step-S06-2026-12-02.md)；S07 故障恢复与生命周期已通过组件预验收，见 [S07 报告](benchmarks/hybrid-step-S07-2026-12-02.md)；S08 固定文件分片已通过组件预验收，见 [S08 报告](benchmarks/hybrid-step-S08-2026-12-02.md)；S09 经剖析决定当前不实施新增 C++ 迁移，见 [S09 报告](benchmarks/hybrid-step-S09-2026-12-02.md)；S10 待执行；后续计划名称不表示已实现或验收。

已选架构保持不变：日志请求和确认使用两条 `rigtorp/SPSCQueue`，回报入口保留现有 C11 MPSC ring，
计算池保留 C++20 有界 MPMC 锁队列。阶段 B 首版由固定 Python 写者调用现有同步文件日志，
新增 C++ 代码统一使用 ISO C++20。

## 实施顺序与交付边界

| 步骤 | 对应阶段 | 代码交付 | 前置条件 |
| --- | --- | --- | --- |
| S00 | A | 固定入口、测量配置和基线证据 | 当前干净提交 |
| S01 | B1 | 同步批提交的原子准入与容量记账 | S00 的实验配置 |
| S02 | B1 | 等待期限、失败传播和关闭排空 | S01 |
| S03 | B2 | 锁定 SPSC 依赖，实现 C++20 双向通道 | S02；容量合同已定档 |
| S04 | B2 | Python 绑定、固定写者与日志适配 | S03 |
| S05 | B2 | 通道对照基准、wheel 与 CI 集成 | S04 |
| S06 | B3 | owner 的异步日志状态推进与执行屏障 | S05 的正确性验收 |
| S07 | B3 | 故障恢复、生命周期与切换验收 | S06 |
| S08 | C | 固定账户分片与端到端额度组合 | S07 |
| S09 | D | 一个经剖析确认的连续热路径迁移 | S08；有明确热点证据 |
| S10 | E | 查询隔离、资源配置及发布验收 | S08；如实施 S09 则需其通过 |

S00 至 S07 构成首个日志流水线交付范围，S08 至 S10 在其后推进。
每步以实现提交和关联的证据提交构成一个交付：先固定干净的实现提交，再运行正式验收并提交摘要。
未完成前置正确性验收时不启用依赖它的运行组合。
缺少生产机器或 SLA 时可以推进离线原型，但生产容量和现场 SDK 验收保持未完成。
S09 只有发现热点才实施；“未发现值得迁移的热点”需有剖析结论，不能记为迁移已完成。

## 模块边界与接口规则

通用 `consumer/ems/persistence` 层继续遵守[包边界规则](../tools/quality/tradecore-import-policy.v1.json)，
不得直接导入 `emt_gateway` 或厂商 SDK。日志写者接受协议接口；兼容层负责提供 `FileJournal` 实现。
原生队列只传递版本化的有界值或句柄，不持有借用的可变 Python 对象。

以下接口已在显式异步文件组合中实现；具体签名与默认关闭边界见 [通道说明](NATIVE_JOURNAL_CHANNEL.md)和 [owner 说明](ASYNC_FILE_DISPATCH.md)：

| 边界 | 必须提供的行为 |
| --- | --- |
| `try_submit` | 预留描述符、记录数、字节和确认额度后整批发布；失败则没有部分准入 |
| `drain_completions` | owner 在单轮预算内消费写者完成；核对 journal、generation、提交标识和日志范围 |
| 写入端口 | 对一个 journal 的一组记录执行现有同步写入；只有同步成功才返回成功完成 |
| 失效与关闭控制 | 使用有界控制状态；不从 SPSC 中间删除元素，不引入第二生产者 |
| 健康与统计 | 区分等待超时、写者停滞、传输完成和业务未决；计数有界且可归因 |

现有同步 `append/append_batch` 成功返回仍代表其持久化合同已经完成。
不能把“已进入 SPSC”的票据作为 `JournalRecord` 返回给旧调用方，也不能直接替换
[OrderBook](../xuanling_tradecore/oms/order_book.py)所依赖的同步提交接口。
默认 Consumer UDS、mmap 日志和受控 SDK 入口继续分别验收，新增组合通过显式配置接入。

## S00 基线与入口定档

**修改位置：** [offline_pipeline.py](../tools/benchmarks/offline_pipeline.py)、
[capacity_baseline.py](../tools/benchmarks/capacity_baseline.py)、
[验收运行器](../tools/quality/run_acceptance.py)及[套件清单](../tools/quality/test_suites.json)。

1. 固定首个同步文件日志入口、owner/写者/SDK 调用线程、回报路由和确认阶段，记录哪些组件为模拟实现。
2. 保留现有单 dispatch 线程、`FileJournal` 基准；增加并发同步批提交实验组合时显式命名，不能覆盖旧口径。
3. 扩展实验清单，记录持久化等级、消息/账户分布、队列和在途上限、单调时钟、CPU/磁盘、轮次及输入种子。
4. 单独记录发压迟到、日志等待和 owner 被同步计算/SDK 调用占用的时间；不把释放 GIL 当成异步完成。

**交付：** 基线报告、配置及原始样本；扩展后的基准帮助与输出说明。
[S00 验收](HYBRID_STEP_ACCEPTANCE.md#s00-基线与入口定档)通过后进入 S01。

## S01 批提交准入与容量记账

**修改位置：** [GroupCommitJournal](../emt_gateway/journal.py)、
[现有日志测试](../tests/test_journal.py)。拟新增 `tests/test_group_commit_capacity.py`。

1. 在创建待提交对象和事件前，原子预留请求数、记录数与字节额度；预算覆盖排队、刷盘、空闲直写和未交付结果。
2. 整个 `append_batch` 要么准入，要么拒绝；处理超大单条、批次超额、整数边界及分配异常。
3. 容量错误与持久化失败分别表达；不足时不阻塞等空间，不写任何该批记录。
4. 保留现有同步成功返回语义。直接写入路径与后台批提交共享总额度，不形成第二套隐藏容量。

**交付：** 有界同步组件、额度快照及分类错误；配置兼容性说明。
[S01 验收](HYBRID_STEP_ACCEPTANCE.md#s01-批提交准入与容量记账)检查全入口额度守恒。

## S02 等待期限与关闭排空

**修改位置：** [journal.py](../emt_gateway/journal.py)、[恢复入口](../emt_gateway/recovery.py)。
拟新增 `tests/test_group_commit_lifecycle.py`；恢复代码仅在发现合同缺口时修改。

1. 将调用方等待期限与后台写入生命周期分开；超时不释放仍被写者访问的载荷或日志所有权。
2. 为可证明未写入、同步成功、部分写入/同步结果不确定定义可诊断结局；不因超时再提交一次。
   批次中某条记录失败导致调用方提前异常时，其余已准入记录仍需完成后台收尾，不能遗留等待者或提前回收载荷。
3. 合并窗口从最早待提交记录计时，新请求不得重置截止时间；条数与字节共同限制批次。
4. 关闭先停止准入再排空。关闭超时可以后续重试收尾；写者仍活跃时不释放文件，不返回伪成功。

**交付：** 失败与超时状态映射、关闭协议、部分写入及恢复证据。
[S02 验收](HYBRID_STEP_ACCEPTANCE.md#s02-等待期限与关闭排空)完成 B1 收口。

## S03 C++20 双向 SPSC 通道

**修改位置：** [CMakeLists.txt](../CMakeLists.txt)、[setup.py](../setup.py)、[MANIFEST.in](../MANIFEST.in)。
拟新增文件如下；具体落点若调整，必须同步更新本清单。

| 拟新增路径 | 职责 |
| --- | --- |
| `native/third_party/rigtorp/` | 锁定的上游头文件及许可证，保持与自有代码分开 |
| `native/third_party/dependencies.json` | 上游完整 SHA、内容哈希、版本、许可证和本地补丁记录 |
| `native/include/xuntrade/journal_channel.hpp` | 描述符、完成记录、容量与所有权合同 |
| `native/src/journal_channel.cpp` | 双向 SPSC、预分配载荷池、有界控制状态和统计 |
| `native/tests/test_journal_channel.cpp` | 原生线程交错、容量、生命周期与异常验证 |

1. 只使用 `try_` 数据操作；固定发布与消费线程，独立处理关闭信号。线程身份和 generation 不匹配时拒绝访问。
2. 保证 `P + Q + W + C <= I`，完成队列有效容量至少为 `I`；记录额度与载荷字节也受限。
3. 载荷构造/移动/析构不依赖 Python、不动态扩容、不抛出；槽位仅在最后访问结束后回收。
4. 原生库、扩展和测试强制 C++20。同步更新 setuptools 与 CMake 的源文件/头文件路径，sdist 包含上游头文件和许可证。
   当前 `MANIFEST.in` 只收集原生 `.hpp/.cpp/.c`，需要显式加入所选上游 `.h`、依赖 JSON 与许可证文件。

**交付：** 原生通道与依赖清单；尚不进行 SDK 调用。
[S03 验收](HYBRID_STEP_ACCEPTANCE.md#s03-c20-双向-spsc-通道)包含 CTest 和并发检查。

## S04 Python 绑定与固定日志写者

**修改位置：** [python_module.cpp](../native/src/python_module.cpp)、[_native.pyi](../xuntrade_omsems/_native.pyi)。

| 拟新增路径 | 职责 |
| --- | --- |
| `native/src/journal_channel_python.cpp` | CPython 3.10 生命周期、参数验证与通道绑定 |
| `xuntrade_omsems/journal_channel.py` | 类型化的原生通道包装；不会自动切换至 Python 队列 |
| `xuanling_tradecore/persistence/async_journal_v1.py` | 通用日志端口、固定 Python 写者与完成分发 |
| `xuanling_tradecore/compatibility/file_journal_sink.py` | 将 `FileJournal` 接入通用端口，隔离 legacy 导入 |
| `tests/test_async_journal_channel.py` | 跨语言、写者、日志身份和资源回收测试 |

1. 在持有 GIL 时验证/复制 Python 输入；原生通道不持有借用对象。需要等待的原生路径不能阻止写者取得 GIL。
2. 单个描述符绑定一个 journal。固定写者直接调用该 journal 的 `append_batch`，不嵌套另一个批提交线程。
3. 请求按发布顺序取走，journal 内记录顺序不变；禁用调用方空闲直写。优先级在 owner 发布前处理。
4. 分别表达传输完成与业务未决。关闭必须协调线程退出和 Python 对象清理，不能靠析构强行结束活跃写者。

**交付：** 绑定、写者和兼容端口；保持现有文件格式与恢复语义。
[S04 验收](HYBRID_STEP_ACCEPTANCE.md#s04-python-绑定与固定日志写者)覆盖真实临时文件与故障 sink。

## S05 对照基准与构建交付

**修改位置：** [wheel_smoke.py](../tools/quality/wheel_smoke.py)、[hybrid.yml](../.github/workflows/hybrid.yml)、
[套件清单](../tools/quality/test_suites.json)。拟新增 `tools/benchmarks/journal_channel.py`、
`tests/test_journal_channel_benchmark.py`，以及专用验收套件 `hybrid_journal`。

1. 用相同接口、有效容量和唤醒策略比较有界锁队列与已选 SPSC；分别测纯 C++、Python 边界、同步文件日志。
2. 输出开放环到达、拒绝和失败、全轮统计、尾部样本数、CPU/RSS、分配次数与排空时间，不只报告最快轮次。
3. 补齐 wheel 隔离环境中的新通道往返及关闭检查，证明从安装包导入，不能依靠工作区头文件或临时编译。
4. Windows/Linux CI 收集新增测试与许可证产物；TSan 与 ASan/UBSan 独立运行，不用 sanitizer 数据报告性能。

**交付：** 对照报告、原始样本、可安装 wheel、扩展哈希及 CI 链接。
[S05 验收](HYBRID_STEP_ACCEPTANCE.md#s05-对照基准与构建交付)不等同于交易全链路验收。

## S06 owner 状态推进与执行屏障

**修改位置：** [Gateway](../emt_gateway/gateway.py)、[EMS 运行时](../xuanling_tradecore/ems/execution_runtime.py)、
[调度器](../xuanling_tradecore/ems/scheduler.py)、[Consumer 执行桥](../xuanling_tradecore/consumer/execution_runtime_v1.py)。
已新增 `xuanling_tradecore/ems/journal_dispatch_v1.py` 和 `tests/test_async_journal_dispatch.py`。
显式文件入口为 `xuanling_tradecore/compatibility/async_file_gateway_v1.py`，离线驱动为
`tools/benchmarks/async_file_dispatch.py`；现有 Consumer/mmap 路由继续回归，未隐式切换。

1. 为首个同步日志组合增加明确的“待日志提交、待确认、允许执行、结果待确认、待核对”状态；owner 是唯一状态写者。
2. 拆分现有同步调用中的准备、日志确认和执行推进，通过内部受控状态关联，不能暴露跳过 `CALL_STARTED` 的公共下单接口。
3. owner 消费有效完成后重新检查执行权、期限、kill switch 和额度，再沿已有 SDK 执行入口调用一次。
4. 标准化回报按完整原生身份交给 owner；保留 MPSC、回报和撤单预算。提交返回前到达的回报也必须正确关联。
5. 新组合只接入已定档入口；旧同步 API 继续保持原语义。默认 UDS 与 mmap 入口不因该步骤自动获得 SDK 或同步落盘能力。

[EMT 提交 worker](../xuanling_tradecore/compatibility/emt_consumer/emt_submit_worker_v1.py)与
[回报 pump](../xuanling_tradecore/compatibility/emt_consumer/emt_callback_pump_v1.py)作为实际桥接边界核对；
它们现有 mmap/执行权合同不直接替换为同步文件日志。缺失适配应单列交付项，不能标记完整入口已通过。

**交付：** 默认关闭的新组合、状态转换表、入口及线程清单、保留通道的回归证据。
[S06 验收](HYBRID_STEP_ACCEPTANCE.md#s06-owner-状态推进与执行屏障)首先使用模拟 SDK。

## S07 故障恢复与生命周期收口

**修改位置：** S02/S04/S06 模块、[恢复逻辑](../emt_gateway/recovery.py)、
[生命周期](../xuanling_tradecore/runtime/lifecycle.py)、[故障监督](../xuanling_tradecore/runtime/fault_supervisor.py)。
拟新增 `tests/test_async_journal_recovery.py`、`tests/test_hybrid_journal_lifecycle.py`。

1. 在发布、写入、同步、确认、SDK 进入和返回各边界设置测试注入点，测试钩子不得成为生产绕过入口。
2. 进程崩溃后仅依日志有效前缀、执行权和核对结果恢复，不把旧内存队列、超时或心跳缺失作为重发依据。
3. 维护有界未决核对表；日志传输额度释放不改变 OMS 资金预留，达到未决上限前停止受影响范围的新准入。
4. 实现停止准入、排空、核对、所有权交接与版本切换；关闭超时保留所有权，禁止活跃线程间热替换队列。

**交付：** 故障矩阵、恢复比对、回退演练、首个日志流水线验收记录。
[S07 验收](HYBRID_STEP_ACCEPTANCE.md#s07-故障恢复与生命周期收口)完成后才进入多分片组合。

## S08 固定账户分片与端到端额度

**修改位置：** [多账户运行时](../xuanling_tradecore/runtime/multi_account_v1.py)、
[多前端候选](../xuanling_tradecore/consumer/multi_frontend_runtime.py)、
[owner IPC](../xuanling_tradecore/consumer/owner_reactor_ipc.py)、[账户路由](../xuanling_tradecore/ems/routing.py)。
拟新增固定分片编排模块 `xuanling_tradecore/runtime/account_shards_v1.py` 与 `tests/test_account_shard_composition.py`。

1. 新增多实例组合，每个资金/风控一致性域唯一 owner；每个分片配置独立的 journal 身份和双向 SPSC。
2. 保持 IPC 身份与 generation 核对，接入额度覆盖传输、owner 在途、日志等待及未交付回复。
3. 先验证 1、2、4 分片及热点账户；计算 worker、写者线程、队列与载荷池均纳入整机预算。
4. 保留现有多前端“一 owner、故障封禁整个拓扑”的语义；独立分片故障范围以实际资源隔离和测试证明，不能仅靠进程数宣称隔离。

**交付：** 固定路由、所有权与故障范围表、跨分片资源报告。
[S08 验收](HYBRID_STEP_ACCEPTANCE.md#s08-固定账户分片与端到端额度)不包含自动扩缩容或共享资金拆分。

## S09 连续热路径迁移

**修改位置：** 根据 S00/S08 剖析选择一个目标模块，并在本步定档确切文件和边界；可涉及
[原生内核](../native/src/kernels.cpp)、[绑定](../native/src/python_module.cpp)及对应 Python 调用模块。
新增测试名称随选定热点确定，先记录后实施，不预先宣称原生文件写者或订单状态机已选为下一目标。

1. 选择完整处理阶段，保留协议版本、整数溢出、幂等、顺序和异常语义；不替换现有回报 MPSC 与计算 MPMC 锁队列。
2. 用相同输入进行 Python/C++20 影子对照；影子不得写权威日志、占用真实预留或调用 SDK。
3. 比较边界转换成本与完整链路收益；若选择原生文件写者，额外验收编码、CRC、LSN、部分写入、轮转和恢复兼容。

**交付：** 热点选择记录、一个连续阶段的实现与对照结果，或有证据的本阶段不实施结论。
[S09 验收](HYBRID_STEP_ACCEPTANCE.md#s09-连续热路径迁移)按实际目标补齐专用用例。

## S10 查询隔离与发布验收

**修改位置：** [进程查询投影](../xuanling_tradecore/read_model/process_order_projector.py)、
[owner 读面](../xuanling_tradecore/consumer/process_owner_read_plane.py)、
[归档](../emt_gateway/journal_archive.py)、[分段存储](../emt_gateway/segmented_archive.py)和对应部署配置。
拟新增混合负载验收驱动 `tools/benchmarks/hybrid_mixed_load.py`。

1. 定档交易、查询、归档和发压器的 CPU/内存/I/O 预算，测量查询洪峰、快照固定与归档轮转。
2. 只在实测收益成立时调整核绑定、NUMA、预热或唤醒策略；不复制其他主机核编号。
3. 使用固定 wheel、配置与格式版本完成长运行、关闭、恢复及回退演练；保留回退包与核对材料。
4. 现场 SDK、PostgreSQL 和宿主机故障验收分别记录前提；缺项不计为发布通过。

**交付：** 目标环境容量报告、运行配置、故障与回退记录、发布结论。
[S10 验收](HYBRID_STEP_ACCEPTANCE.md#s10-查询隔离与发布验收)通过后才能声称相应范围可用。

## 每步提交要求

每个步骤提交实现、对应测试、配置变化、帮助/接口说明和本步验收记录，更新版本化测试套件与阶段状态。
新增文件路径若变更，同步更新两份清单，避免测试计划与实际代码脱节。
运行产物放入被忽略的 `build/`，经审阅的无敏感数据摘要放入 `docs/benchmarks/`，
引用原始产物位置和哈希；测试账户、凭据、SDK 包及真实交易载荷不进入 Git。
提交并推送后核验远端 SHA。历史通过数不能作为本步骤新实现的验收结果。
