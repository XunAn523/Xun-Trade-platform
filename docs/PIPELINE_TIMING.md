# 显式文件分片分阶段时延诊断

诊断默认关闭，`AsyncFileShardFactoryV1(..., trace_capacity=16384)` 显式启用。
每个分片预分配 owner/writer 两个单生产线程缓冲，每缓冲最多 65536 条；默认诊断配置各 16384 条。
满额或线程归属错误记 dropped，不阻塞、不扩容、不改变交易决策。对象和字符串有界，条数上限不等于 RSS 硬上限。
只保存时间戳、阶段、既有命令 ID、票据和数值；不保存订单载荷或凭据。

时间统一使用同机 `perf_counter_ns`。跨机器时间不可直接相减；测试注入时钟不用于本诊断。
运行时无诊断磁盘 I/O；正常排空、停止生产者、join 写者并关闭文件后才导出 `pipeline-timing.json`。
导出失败、缺失或 dropped 使诊断验收失败，不伪造完整时间线；进程崩溃前内存记录未导出也不是无丢失证据。

关联覆盖计划到达、实际发出、子进程接收、owner 准入、CALL_STARTED 提交、写者接收/解码、
文件写入、flush/fsync、确认可见、执行权复核及 SDK 调用、结果日志、回复生成与交付。
实际文件分段来自既有 `FileJournal.last_append_timing`，没有替换或跳过刷盘。
SDK 段含结果校验；IPC 段含发送排队、OS 调度和接收轮询，不能解释为纯网络延迟。

`stages_ns` 是互不重叠的计划到达至交付墙钟分段，总和必须等于原始延迟。
`file_nested` 为对应 sink 段内的嵌套测量，不可再次加进总和。
回报入队/收集和持久化另留原始事件，可能晚于下单回复，不能把重叠时间叠加成关键路径。
乱序、缺失、重复或丢失记录拒绝生成完整归因；没有通过诊断归因推断未观测的内核/磁盘根因。

```powershell
uv run --locked --extra ci python -m tools.benchmarks.hybrid_mixed_load --seconds 60 --shards 2 --rate 2 --burst 4 --repeats 3 --trace-capacity 16384 --output build/acceptance/P01/timing.json
uv run --locked --extra ci python -m tools.benchmarks.trace_overhead --output build/acceptance/P01/overhead.json
```

正式测量使用干净提交。后者保留三对 10 秒、相同配置的关闭/开启诊断轮次，交替顺序，记录全部延迟/资源；
共享主机波动下不将更快一轮当作收益。前者维持 S10 的 5000 ms 本地门槛与相同 fsync 等级，不代表生产 SLA。
