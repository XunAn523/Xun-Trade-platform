# S02 等待期限与关闭排空预验收 — 2026-12-02

实现提交：`a1f4d044ee8b16139924171914f48a2c5e6a2c8c`，两平台正式验收工作区 clean。
结论：S02 本地预验收通过，B1 同步批提交阶段收口；可进入 S03 原生通道实现。

## 正式结果

Windows 与 WSL 的 `journal_batch` 均为 **86 passed、3 skipped**。跳过的 3 项均为既有 PostgreSQL Gateway 集成，
完整节点、原因、耗时、源码/锁/套件哈希与摘要哈希见 [机器可读证据](hybrid-step-S02-2026-12-02.json)。
新增生命周期用例 26 项，连同 S01 容量、并发恢复实验和既有 Gateway/日志测试一起执行。

```bash
python -m tools.quality.run_acceptance --suite journal_batch --output-dir build/acceptance/S02/<platform>
```

实际使用 Windows `.venv/Scripts/python.exe` 和 WSL `.venv-linux/bin/python`，退出码均为 0。
Ruff、敏感内容与 diff 检查通过。首次诊断中有一个过强的优先级断言，修正为合同要求后重新验收；
没有将失败运行计入正式通过结果。

## 用例与实际结果

| 编号 | tests/test_group_commit_lifecycle.py 测试节点 | 实际结局 |
| --- | --- | --- |
| S02-01 | test_wait_timeout_keeps_credit_until_real_completion（direct 开/关） | timeout=unknown；后台只调用一次；未完成时额度不回收，放行后归零 |
| S02-02 | test_first_batch_failure_settles_all_admitted_records_and_fences；test_failure_before_delegate_is_provably_not_written；test_direct_failure_is_unknown_and_fences_future_requests | 覆盖部分写、OSError、SystemExit、不完整/非法/错误身份结果；尝试写入为 unknown，未进入 sink 为 not_written；尾记录全部收尾、写者封禁 |
| S02-02 | test_fsync_failure_has_no_durability_claim_but_recovery_keeps_valid_prefix；test_partial_file_write_recovers_only_the_verified_prefix | fsync 失败不返回成功；真实文件恢复完整有效帧。第二帧部分写时只保留第一帧并截断尾部 |
| S02-03 | test_oldest_admission_deadline_is_not_restarted_after_slow_flush；test_priority_cannot_starve_ordinary_or_overtake_same_command；test_byte_limit_splits_flushes_without_dropping_records | 最老请求已到期时不再等待合并；普通记录获得槽位/字节，同命令保持顺序；单次写入不超过 210 字节的实验上限 |
| S02-04 | test_close_timeout_is_not_success_and_can_be_retried；test_close_timeout_retains_the_real_file_lease | 连续两次关闭超时均报错；恢复后可重试完成；关闭超时期间第二写者不能取得真实文件租约 |

## 交付边界

接口、默认值、结局分类和关闭顺序见 [同步批提交合同](../GROUP_COMMIT_CONTRACT.md)。
只有底层成功并返回全部匹配记录，原同步 API 才成功。超时后不能重发，仍需业务层核对；
传输额度归零不代表资金预留可以释放。恢复入口与 FileJournal 格式未改动。

本步骤验证的是进程内故障和重开文件，不是宿主机掉电。未测试真实 SDK、生产磁盘与 PostgreSQL 外部集成；
没有声称异步 owner 或 SPSC 已接入，本步骤也不产生新的生产性能结论。
