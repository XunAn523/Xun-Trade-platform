# 同步批提交接口与容量合同

`emt_gateway.journal.GroupCommitJournal` 是有界同步适配器。`append/append_batch`
成功返回表示底层持久化调用成功；它不使用 SPSC，也不将排队成功当作持久化成功。

## S01 参数与拒绝语义

| 参数 | 默认值 | 允许范围 | 作用 |
| --- | ---: | --- | --- |
| `max_inflight_requests` | 1024 | 1..65536 | 所有已准入、未交付的调用总数 |
| `max_inflight_records` | 4096 | 1..1048576 | 上述调用持有的记录总数 |
| `max_inflight_bytes` | 16777216 | 1..1073741824 | 上述调用的编码帧字节总数 |
| `max_record_bytes` | 65536 | 1..196683 | 单条完整编码帧上限；底层 FileJournal 可有更严格限制 |
| `max_batch_size` | 64 | 1..1024 | 每次底层刷盘记录上限，独立于在途上限 |

以上整数参数拒绝 bool、浮点数、零、负数及超界值。字节口径是现有 FileJournal 的
固定头/提交标记加 UTF-8 身份字段，摘要保存在固定头中；不是 Python 堆或 RSS 字节数。
Python 对象和 Event 的数量另受请求数/记录数上限约束。

`append_batch` 接收 `JournalAppend` 的 tuple 或 list。先固定不可变批次，再检查大小；
在一个锁内预留三项额度，然后创建待提交对象与 Event。任一维度不足时抛出
`JournalCapacityError`（`JournalFailure` 子类），该批没有发布、没有写入，不等空间。
输入身份错误、底层写入错误仍为 `JournalFailure`，不得把写入错误当作可安全重试的容量拒绝。

额度覆盖准备、排队、正在写入、已完成但调用方未取走结果四个阶段。
调用方离开和全部后台记录收尾都满足后才回收；构造对象失败则撤销整批预留。
空闲直写使用同一组额度，后台写入活跃时禁用直写。不得由另一个调用者直接访问包装的 sink。

`capacity` 返回不可变快照：`requests/records/bytes`、对应 `peak_*`、对应 `max_*`。
正常排空并取走全部结果后前三项为零；峰值不会超过配置。返回结果由调用方继续持有的内存
已经离开传输范围，业务未决/资金预留另由上层管理，不能用这里的额度回收触发释放。

## 单独的并发实验入口

```bash
python -m tools.benchmarks.group_commit_baseline --submitters 4 --requests 32 --records-per-request 2 --inflight 4 --output build/acceptance/S01/group-normal.json
python -m tools.benchmarks.group_commit_baseline --submitters 4 --requests 32 --records-per-request 2 --inflight 1 --output build/acceptance/S01/group-overload.json
python -m tools.quality.run_acceptance --suite journal_batch --output-dir build/acceptance/S01/journal-batch
```

正式命令要求 clean 提交；`--allow-dirty` 仅供诊断。实验组合名为
`concurrent_sync_group_commit_v1`，由固定数量调用线程并发提交、一个日志线程刷盘。
它是闭环实验，报告成功/拒绝/失败/未决、恢复记录数、等待分位数、刷盘批大小和三项额度；
不替代 S00 的固定到达计划，不输出稳定开放环容量结论。没有 SDK 或生产账户副作用。
