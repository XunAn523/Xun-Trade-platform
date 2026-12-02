# S00 基线与入口预验收 — 2026-12-02

实现提交：`392fdfe473b1b9ec43c339fb71c40e7f6e0641fe`；正式测试与容量测量均为 clean 工作区。

结论：S00 本地预验收通过，允许进入 S01。生产 SLA、真实 SDK 与宿主机掉电验收待补；未启用 SPSC。

## 入口与配置

- `offline_sync_file_v1`：1 个生产者、1 个 dispatch 线程、3 条调度 lane；一个模拟账户，确定性递增 ID，无随机种子。生产 owner 数为 0。
- 命令和回报使用同步 FileJournal；dispatch 线程执行日志与模拟 SDK。回报先 fsync 再 ACK，ACK 本身不另行刷盘。没有 GroupCommit、mmap 或 SPSC。
- 路由/对象构造在生产者线程同步完成；分别记录 generator_lateness、routing_and_domain_batch、journal_call_wait、journal_flush、simulated_sdk_call（C3→C4）。
- 每组 120 请求，重复 3 轮，另各有 3 轮 burst。正常 50/s、每 lane 容量 64；过载 2000/s、容量 2、模拟 SDK 延迟 2000 μs；batch 32、计算 workers 1、实验阈值 100 ms。
- 共 24 轮、2880 个 offered；每轮独立进程，两个平台串行测量。样本不足以确定稳定容量，尤其不能把完成请求的 P99 作为所有请求的 P99。

## 正式回归

| 环境/套件 | 通过 | 跳过 | 原始证据与 SHA-256 |
| --- | ---: | ---: | --- |
| linux-native | 248 | 4 | `build/acceptance/S00/linux-native/summary.json` / `989d2d3ea126c32a9c3f9f6f77c9d22c9c5e709029c50837d040b0b558dfd810` |
| linux-reference | 54 | 2 | `build/acceptance/S00/linux-reference/summary.json` / `1fb3da7d8484bb92307e81ae739ab434eeadbcdb3fac04ff009bde42e7f9f2cf` |
| windows-native | 218 | 34 | `build/acceptance/S00/windows-native/summary.json` / `8ade3677bf34b3ddc8bea1e76f2f78cfbe1e4304dd6f91bfb8156a0fa250d973` |
| windows-reference | 54 | 2 | `build/acceptance/S00/windows-reference/summary.json` / `d0f7f0dac65a26e5b6cbee8f43f68c5993d16284c97cac892de88b8e9ae773d1` |

Windows 的平台 skip 由 Linux 同套件补验；Linux 4 项依赖 PostgreSQL/平台条件的 skip 及参考模式 2 项 native-only skip，逐节点原因保留在 results.json，不作为已执行节点。两平台另各有 10 个 subtests 通过。

## 逐轮结果

| 组合 | rate | 轮次 | 完成/拒绝 | 完成 P99 ms | 发压迟到 P99 ms | SDK P99 ms | fsync P99 ms |
| --- | ---: | ---: | --- | ---: | ---: | ---: | ---: |
| linux-normal | 50 | 1 | 120/0 | 8.732 | 0.620 | 0.007 | 3.086 |
| linux-normal | 50 | 2 | 120/0 | 14.987 | 0.459 | 0.015 | 4.014 |
| linux-normal | 50 | 3 | 120/0 | 9.144 | 0.876 | 0.009 | 3.044 |
| linux-normal | 0 | 1 | 120/0 | 595.016 | 0.749 | 0.010 | 3.243 |
| linux-normal | 0 | 2 | 120/0 | 8804.377 | 0.591 | 0.014 | 447.671 |
| linux-normal | 0 | 3 | 120/0 | 14157.632 | 0.588 | 0.009 | 349.222 |
| linux-overload | 2000 | 1 | 7/113 | 292.788 | 0.346 | 2.295 | 66.948 |
| linux-overload | 2000 | 2 | 8/112 | 234.339 | 0.509 | 2.258 | 73.699 |
| linux-overload | 2000 | 3 | 7/113 | 6447.757 | 0.190 | 2.194 | 970.477 |
| linux-overload | 0 | 1 | 6/114 | 46.299 | 0.485 | 2.210 | 2.197 |
| linux-overload | 0 | 2 | 6/114 | 43.389 | 0.505 | 2.212 | 2.569 |
| linux-overload | 0 | 3 | 6/114 | 2684.388 | 0.505 | 2.249 | 708.391 |
| windows-normal | 50 | 1 | 120/0 | 18149.216 | 15.761 | 0.008 | 555.977 |
| windows-normal | 50 | 2 | 120/0 | 48.762 | 16.084 | 0.005 | 11.921 |
| windows-normal | 50 | 3 | 120/0 | 30.678 | 15.087 | 0.006 | 9.668 |
| windows-normal | 0 | 1 | 120/0 | 1575.635 | 0.473 | 0.015 | 10.680 |
| windows-normal | 0 | 2 | 120/0 | 5844.208 | 0.532 | 0.008 | 601.141 |
| windows-normal | 0 | 3 | 120/0 | 2918.521 | 0.590 | 0.006 | 187.157 |
| windows-overload | 2000 | 1 | 7/113 | 487.301 | 15.069 | 14.416 | 291.357 |
| windows-overload | 2000 | 2 | 7/113 | 3048.728 | 14.721 | 16.856 | 502.085 |
| windows-overload | 2000 | 3 | 7/113 | 6526.137 | 15.426 | 17.023 | 4307.575 |
| windows-overload | 0 | 1 | 7/113 | 103.846 | 0.463 | 13.338 | 1.368 |
| windows-overload | 0 | 2 | 7/113 | 111.731 | 0.475 | 16.132 | 1.093 |
| windows-overload | 0 | 3 | 7/113 | 116.710 | 0.614 | 16.712 | 2.711 |

## 可复现证据

全部轮次的组成、硬件/磁盘、编译器、扩展哈希、锁文件哈希、CPU/RSS、排空及期限内完成率见 [S00 机器可读证据](hybrid-step-S00-2026-12-02.json)。Windows 使用系统临时目录所在 C 盘，WSL 使用 ext4 `/tmp`；不将两个磁盘结果解释为语言性能差异。

```bash
python -m tools.quality.run_acceptance --suite native_core --output-dir build/acceptance/S00/<platform>-native
python -m tools.quality.run_acceptance --suite python_reference --output-dir build/acceptance/S00/<platform>-reference
python -m tools.benchmarks.capacity_baseline --rates 50 --orders 120 --repeats 3 --capacity 64 --deadline-ms 100 --output-dir build/capacity/S00/<platform>-normal
python -m tools.benchmarks.capacity_baseline --rates 2000 --orders 120 --repeats 3 --capacity 2 --broker-delay-us 2000 --deadline-ms 100 --output-dir build/capacity/S00/<platform>-overload
```

S00-01/04 对应组成字段与编译器/哈希检查；S00-02 对应上述全部轮次；S00-03 对应 `test_injected_late_generator_and_slow_broker_remain_in_measurement` 和固定到达计划测试。`--generator-delay-us` 可独立注入发压迟到。

并发同步批提交实验留在 S01，使用单独名称，避免改变本基线。基线是短时组件实验，未完成生产容量、真实 SDK 或混合负载验收。
