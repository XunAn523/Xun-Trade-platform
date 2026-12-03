# 双通道 D00–D04 实施与验收

日期：2026-12-03。范围按用户要求收敛到 D04；D05 真实 SDK、D06 性能定档和 D07 整机故障/执行权交接暂不推进。
v2 默认关闭，只有明确选择 `enabled=True, durability="async_ram_v2"` 才允许组合启动。
原 v1 持久化屏障保持原合同。本文的测试结果不代表生产环境低延时或掉电安全已验收。

## D00：协议、配置与容量合同

已实现 C++20/Python 对应的固定 512 字节帧：小端、独立版本和 magic、固定字段偏移、CRC32、保留字节验证。
包含完整命令、账户/generation/epoch、策略幂等身份、撤单关联、数量/价格/累计成交、额度授权、native identity、SDK 来源及序号。
磁盘编码不包含 C++ 结构体 padding 或指针。超长文本、非法类型、旧版本和坏帧被拒绝。

内存接收、SDK 返回、券商状态与后续 durable 水位分别表示；异步 RAM 接收不作掉电承诺。
容量配置有上限、应急槽、70%/50%水位、未落盘年龄及有界 WAL 参数；事件速率公式输出的是载荷下界，布局和进程开销另计。
生产 CPU/吞吐/延迟指标留到 D06 固定，本阶段不虚构指标。

验收：Windows x64 / MSVC C++20；Python 协议测试 **20 passed**，CMake/CTest **5/5 passed**（含原生逐字节损坏、版本拒绝及既有测试）。
本机 CMake 不在 PATH，使用已有 Visual Studio BuildTools 内的 cmake/ctest 绝对路径成功构建；未改主机配置。
CI 增加 `dual_channel_v2` 清单，两平台执行同一套用例；Linux/消毒器结果以远端实际运行记录为准。

## D01：队列与共享 RAM

已实现 C++20 固定布局共享 RAM：4 个生产者各自的新单、撤单、回复 SPSC，加控制、回报 MPSC、事实、OMS 实时副本及保留段环。
共享区不保存绝对指针，启动验证 ABI/config/generation；supervisor 持有映射生命周期，角色 claim 拒绝第二个 owner。
Windows 使用非文件映射，Linux 使用 shm_open；严格模式检查 VirtualLock/mlock，失败拒绝启动，不偷偷降级。
锁页仅是本阶段启动合同，目标机工作集/内存额度仍需 D06 验收。

Boost.Atomic **1.86.0** 及所需头文件模块按完整提交和 SHA-256 固定，许可证 **BSL-1.0** 随发行包携带；未修改上游源码。
只使用原生 lock-free uint64 IPC 原子，静态断言禁止锁模拟；禁用 MSVC 自动链接，不引入 Boost 锁库。
MPSC 最多尝试 8 次，取得槽位后必定发布；回报失败置缺口。FIFO 占位后生产者中断不能跳洞。

验收：Windows Python **25 passed**；CTest **6/6 passed**。覆盖跨进程发布/进程退出后 guardian 留存、同区不同映射地址、满环/100 次回绕、
4 线程合计 40,000 条 MPSC 顺序与完整性、抢占及占位后进程崩溃、重复角色和配置拒绝、Python/C++ 字节一致。
严格锁页测试允许“锁页成功”或明确拒绝；普通 CI 功能测试显式 `lock_pages=False`，不作为严格性能配置验收。
新增原生用例纳入已有 Linux ASan/UBSan、TSan 构建，远端结果单独核验。

## D02：C++20 EMS

已实现 C++20 单 owner 和原生 `Sdk` 接口；离线 `OfflineSdk` 明确只作测试。Python 只在启动/接入时编码；原生 run 循环释放 GIL。
owner 独占定长幂等表、整数额度与活动占用；回报/控制/撤单/新单按固定轮次预算推进，调用 SDK 前复查期限与封禁状态。
意图和结果使用两份容量令牌，不预占有空洞的序号；只有实际 SDK 调用才增加 sdk_calls。
慢回复消费者只阻止自身新命令，回报事实仍可推进；可重建的策略回报通知满额计入 reply_gap，禁止丢权威事实。

重复 grant 不增加额度，收缩不覆盖已用额度；重复订单不再调用 SDK、冲突身份封禁。历史身份不淘汰重发，容量耗尽拒绝新身份。
资金单位采用预授权的 `price × quantity` 整数风险预算，跨买卖方向按总额保守占用；成交转 spent，撤单请求不释放，匹配终态仅释放未成交部分。
这不是完整的证券可卖库存/交易规则风控；实盘的证券和账户许可必须在 D05 适配验收前明确接入，不能把离线总风险预算当作券商级风控。
grant 是当前 generation 的累计消费上限，不能使用滞后 OMS 的“可用余额”直接覆盖它。
首版身份表在 generation 内不淘汰记录，最多探测32个槽；历史未知身份拒绝执行。
因此 `max_orders` 是身份槽上界，碰撞时可能提前拒绝，长会话容量/分代及真实速率仍需 D06 定档，不把它宣称为无限运行能力。

验收：Windows Python **36 passed**；CTest **7/7 passed**。包含不启动采集/WAL/OMS仍执行、身份重复/冲突、期限、预算、撤单 native identity、
部分成交/终态/重复回报、回报缺口和未知身份封禁。原生测试在初始化后计数 100 次完整新单执行，项目 C++堆分配为 **0**，durable 水位始终为 0。
SDK 内部行为、系统调用采样及真实目标机延迟仍属 D05/D06；本阶段不将测试适配器描述为真实 SDK。

## D03：采集、WAL 与水位

已实现独立 C++20 采集和 WAL worker。采集只复制 RAM：保留环发布 → captured 水位 → EMS 环回收；实时 OMS 副本满额仅记 oms_gap。
WAL 不能读取/回收尚未被 captured 确认的副本，所以“复制已提交但 captured 未更新”可重新检查并完成交接，避免双边同时回收。
WAL 先写帧、flush 数据，再写交替槽 CRC 提交记录并 flush，最后发布 durable 水位并回收保留环。
published/captured/durable/oms_applied 分开，写失败不提升 durable。文件/目录操作全部处于 WAL worker；磁盘目录另有进程排他锁。

1 MiB/1 ms 为默认合批上限，不作刷盘延迟承诺。启动预建固定数量的段；轮转只打开已建文件。
首版磁盘预算是每 generation 固定容量，耗尽时封禁新增风险，不循环覆盖旧段；D04 不自动删除尚需恢复的事实。
写者重开先校验 durable 连续前缀。提交文件与共享水位不一致时拒绝自动恢复，需要后续离线核对；不会重放 SDK。

验收：Windows Python **44 passed**；CTest **8/8 passed**，覆盖同一复制/刷盘故障矩阵。
已验证两处采集交接中断、延迟合批、写入/数据 flush/提交 flush/flush 后 RAM 确认前故障、轮转重开、坏前缀拒绝、固定磁盘预算耗尽、OMS 停滞时 RAM 仍回收。
注入故障不等于物理 SSD 故障或掉电试验；Windows 文件及目录元数据的整机恢复等级留待 D07 实测，不能据此宣称掉电零丢失。

## D04：异步 OMS 与补读

已实现 Python 异步 reducer、WAL reader、独立 OMS 进程及 `OfflineRuntime` 组合。
EMS、采集、WAL、OMS 是四个不同 PID，guardian 独立持有共享 RAM；只通过队列/水位交接，不逐单询问 OMS。
OMS 按连续 event_seq 处理，维护订单/撤单状态、风险占用/已消耗额度、实际成交资金变动、费用与持仓增量。
在 512 字节帧中补齐累计实际成交金额、费用、成交身份及 vendor_code，SDK 接口返回固定 POD 结果；不把委托限价金额当作实际成交账。
金额与数量使用固定整数单位，初始现金、持仓、证券许可和券商交易规则仍需 D05 接入已核验状态。

OMS 实时副本缺口不固定 RAM；从自身连续水位经 WAL 补读，按序去重后接回实时流。
重启从 WAL 重建，既有实时副本只作可重建通知，**不会向 EMS 重发 SDK 命令**。
查询快照由 OMS 进程原子替换并 flush，明确输出 applied/durable 和未持久化事件数。
查询快照不是允许删除 WAL 的恢复检查点，首版保留整个有界 generation；后台数据库/归档可接消费接口，但没有增加热路径往返。
未决意图/unknown 只暴露核对需求，不自动补发订单。

本地最终 **59 项 Python 用例通过、无跳过**；CTest **8/8 通过**，sdist 构建的 wheel 在隔离环境安装和 v2 消费烟测通过。
四进程试验在暂停 WAL 和 OMS 时完成12笔离线 SDK调用，published/captured=25、durable/OMS=0。
恢复 WAL 后 durable=25，OMS仍暂停；恢复及强制结束/重启 OMS 后重建相同12单视图，SDK调用仍为12。
随后注入1条成交：最终四水位=26、风险占用1100、风险消耗100、现金变动-100，四个子进程正常退出。
其他用例覆盖丢实时副本、实时环满、WAL补读、重复/冲突/旧generation、成交/费用账务、坏WAL封禁、慢SDK导致下一单过期。
补充复核：拒绝与成交量矛盾的 WORKING/PARTIAL 回报；外国账户/epoch 回报以带原身份说明的异常事实归入本 owner 流，
封禁新增风险而不破坏 WAL 连续性；OMS 拒绝没有预授权预算的执行意图。
最终验收以同目录的后续结果及远端 CI 为准；D05–D07 按用户要求停止在本范围外。

## 启用与演示

这是显式离线测试入口，不能连接真实柜台。先完成原生扩展安装（如 `uv sync --locked --extra ci --python 3.10`），再运行：

```powershell
.venv\Scripts\python.exe -m xuanling_tradecore.dual_channel_v2.demo --root build/v2-demo-new --orders 12 --unlocked-test-ram
```

`--root` 必须是新的空目录；示例输出四水位、子进程状态及 OMS 查询视图。
`--unlocked-test-ram` 明确仅用于开发功能验证；删去该参数即要求 guardian/原生进程锁页成功，失败不进入运行状态。
正常关闭顺序为停止 EMS、排空采集、刷盘 WAL、补齐 OMS；尚未进入 owner 的命令列在 `unexecuted_on_close`，不冒充已执行。
排空失败会报告错误并保留 guardian 映射对象用于检查，不宣称关闭成功。

## 分步推送记录

| 阶段 | 实现提交 | 范围 |
| --- | --- | --- |
| D00 | `c31e0d7` | 配置、完整固定帧基础、异步持久化状态 |
| D01 | `8080b8a` | IPC 原子依赖、共享 RAM、SPSC/MPSC |
| D02 | `d1a8b3e` | 原生 EMS、幂等/额度/撤单/回报 |
| D03 | `04a3f2e` | RAM 采集、独立 WAL、水位与故障矩阵 |
| D04 | `f3201dd`；校验补强 `d2c3d96` | 异步 OMS、补读、四进程组合与发行包验证 |

D00–D04 各阶段实现提交均已推送并通过远端 workflow。
最终实现 `d2c3d965828255bc36a5fe5b52be8e3d8009b71b` 的[CI #47](https://github.com/XunAn523/Xun-Trade-platform/actions/runs/47032529406)已成功：
Windows/Linux 业务回归、原生构建/CTest、ASan/UBSan、TSan、sdist→wheel 隔离安装及静态检查全部通过。
最终新增用例在本地与 Linux 各 **59 passed / 0 skipped**，Windows 对应清单及全部26个作业步骤成功。
原生线程压力测试包含同一虚拟地址上的20,000条SPSC、40,000条MPSC，以便TSan实际观察双方访问；不同地址映射和跨进程验收另行覆盖。

[结构化验收结果](benchmarks/dual-channel-D00-D04-2026-12-03.json)记录每阶段 commit、CI链接、报告哈希、用例统计和演示水位。
本地开发期间报告保留 dirty 标记，不冒充正式提交结果；最终 Linux/消毒器 artifact 为 clean `d2c3d96`，Windows 以完成的作业步骤记录核验。
公开 artifact 镜像尚未暴露最终 Windows 压缩包不影响其已成功的 CI 结论，未将旧提交的报告替代为新提交证据。

交付结论：**D00–D04 代码与离线功能预验收完成；新组合默认关闭。D05–D07 未实施，本次不认定真实券商、目标机性能或整机掉电验收通过。**
