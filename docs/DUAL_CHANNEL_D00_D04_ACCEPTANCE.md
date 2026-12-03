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

待实施。

## D03：采集、WAL 与水位

待实施。

## D04：异步 OMS 与补读

待实施。
