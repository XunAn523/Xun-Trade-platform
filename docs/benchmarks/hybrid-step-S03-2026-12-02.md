# S03 C++20 双向 SPSC 通道预验收 — 2026-12-02

实现提交：`8dc90da384380f2ea6c9798359bfd4d6f2c05ffe`；正式四组运行均为 clean 提交。
结论：S03 本地预验收通过，允许进入 S04。这里验证原生内存通道，尚无 Python 写者、交易调用或生产启用。

## 构建与检测

| 运行 | 编译器/配置 | 结果 |
| --- | --- | --- |
| Windows CMake | MSVC 19.44，Release，ISO C++20 | CTest 2/2 通过 |
| WSL CMake | GCC 13.3，Release，ISO C++20 | CTest 2/2 通过 |
| ASan + UBSan | 独立 RelWithDebInfo 构建，halt_on_error，泄漏检查开启 | CTest 2/2 通过，无 sanitizer 告警 |
| TSan | 独立 RelWithDebInfo 构建，halt_on_error，测试子进程 setarch -R | CTest 2/2 通过，无数据竞争报告 |

完整命令、输出和哈希见 [机器可读证据](hybrid-step-S03-2026-12-02.json)。
首次 TSan 诊断因 WSL 地址布局在测试启动前失败（unexpected memory mapping，另一个测试启动段错误）；
原始失败保留在 diagnostic 部分。使用进程级 `--disable-aslr` 后重新在固定提交完整构建验收通过，
未修改系统 sysctl。该限制必须在目标 Linux/CI 上继续核对，不能用首次失败运行作为通过证据。
MSVC 的 C4324 来自上游缓存行对齐所需填充，未修改或隐藏上游头文件。

## 用例映射

| 编号 | native/tests/test_journal_channel.cpp 入口 | 实际结果 |
| --- | --- | --- |
| S03-01 | limits；many_wraps | 空/满与超界拒绝；容量 1 和 7 共 70000 次往返，载荷与票据 FIFO 无损坏/重复；每次载荷填满配置槽位 |
| S03-02 | ownership_and_paused_completion；independent_credit_dimensions_and_failures；many_wraps | 暂停消费与保留确认时额度不释放；各维度独立生效，阶段守恒；全部正常/失败确认 ACK 后归零 |
| S03-03 | ownership_and_paused_completion；limits | 第二 writer、错误 owner、旧 generation、错误票据、重复确认、关闭后访问拒绝；不会推进其他请求 |
| S03-04 | many_wraps；close_wakes_sleeping_writer | 发布/休眠交错和 100 次关闭唤醒通过；writer 未排空或确认未 ACK 时关闭不成功 |
| S03-05 | 两平台 CTest、独立 sanitizer 构建 | 全部通过；编译期断言标准及目标原子类型，运行并发测试未报告异常 |

## 依赖与使用边界

采用 rigtorp/SPSCQueue 的 `cd49c7cb430fbb298d981c1793c0d46348c4c9d5`，MIT，未打补丁。
头文件/许可证 SHA-256 在依赖清单中锁定，`check_native_dependencies.py` 验证通过。
setuptools、CMake 与 MANIFEST 均加入新源文件、上游头文件和许可证；完整 wheel 安装验收留给 S05。

[通道合同](../NATIVE_JOURNAL_CHANNEL.md)记录角色、容量、确认和关闭顺序。载荷池单通道最高 64 MiB，
两个队列有效容量均为 I；确认必须在 owner 处理后显式 ACK。数据通道使用 try 操作，等待使用独立有界唤醒状态。
整体不宣称 wait-free，sanitizer 耗时不作为性能结果。外部线程 join 后才能析构通道。
C11 回报 MPSC 与 C++20 MPMC 计算池保持既定选型，真实 SDK、生产磁盘和宿主机掉电验收仍待补验。
