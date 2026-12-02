# S01 批提交准入与容量预验收 — 2026-12-02

实现提交：`c1daee0b6b6b1c0480f2d6791edb1da78c2628c6`，正式运行工作区 clean。
结论：S01 本地预验收通过。Windows / WSL 的 `journal_batch` 均为 **60 passed、3 skipped**；
跳过项均为未配置 PostgreSQL 的既有 Gateway 集成用例，未将其记为通过。

## 修改与合同

详见 [同步批提交接口](../GROUP_COMMIT_CONTRACT.md)。新增三维共享额度、整批拒绝、
未交付结果记账、分配失败回滚；直写与工作线程互斥访问 sink。同步成功返回语义不变。
新增 `journal_batch` 套件，新增测试也登记到 `native_core`，CI 可覆盖。

## 用例映射

| 编号 | 测试节点（tests/test_group_commit_capacity.py） | 结果 |
| --- | --- | --- |
| S01-01 | test_invalid_limits_never_start_a_writer；test_oversize_request_is_rejected_atomically；test_byte_budget_counts_utf8_bytes_not_characters | 25 组非法配置、整批/单条超额与 UTF-8 字节口径通过；零写入、零残留 |
| S01-02 | test_last_credit_has_exactly_one_winner_for_the_entire_batch；test_other_dimensions_reject_even_with_request_slots_remaining | 8 个调用者争抢 1 请求/2 记录额度，仅一个整批成功；记录和字节维度独立生效 |
| S01-03 | test_writing_and_direct_calls_share_capacity；test_completed_but_not_delivered_result_retains_capacity | 写入暂停和交付暂停仍占额度；直写无隐藏额度 |
| S01-04 | test_pending_allocation_failure_releases_whole_reservation；test_direct_and_worker_never_enter_delegate_concurrently | 第二个描述符构造失败时整批回滚；sink 峰值并发写者为 1；最终额度归零 |

## 并发实验

两平台分别运行 `concurrent_sync_group_commit_v1`，4 个调用线程，每线程 16 次请求，每请求 2 条记录。

| 平台 | 在途请求上限 | offered | 完成 | 拒绝 | failed/unresolved | 恢复记录 |
| --- | ---: | ---: | ---: | ---: | --- | ---: |
| Windows | 4 | 64 | 64 | 0 | 0/0 | 128 |
| Windows | 1 | 64 | 16 | 48 | 0/0 | 32 |
| WSL | 4 | 64 | 64 | 0 | 0/0 | 128 |
| WSL | 1 | 64 | 16 | 48 | 0/0 | 32 |

各轮最终 requests/records/bytes 均为 0，峰值和所有刷盘批大小、分位数见
[机器可读证据](hybrid-step-S01-2026-12-02.json)。这是闭环组件实验，不据此声称 SPSC 收益或稳定容量。

## 复现与保留项

```bash
python -m tools.quality.run_acceptance --suite journal_batch --output-dir build/acceptance/S01/<platform>
python -m tools.benchmarks.group_commit_baseline --submitters 4 --requests 16 --records-per-request 2 --inflight 4 --output build/acceptance/S01/<platform>-normal.json
python -m tools.benchmarks.group_commit_baseline --submitters 4 --requests 16 --records-per-request 2 --inflight 1 --output build/acceptance/S01/<platform>-overload.json
```

Ruff、敏感内容检查、diff 检查通过。实际调用使用 Windows `.venv/Scripts/python.exe` 与 WSL `.venv-linux/bin/python`。
等待期限、写失败后的统一封禁、关闭重试和批次字节上限留给 S02；S01 尚未引入超时 API。
真实 SDK、生产机器、持久化掉电和 PostgreSQL 外部集成仍待补验。
