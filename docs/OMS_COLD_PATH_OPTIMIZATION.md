# OMS 冷通道优化与验收

按快照隔离、消费等待、flush 追踪的顺序交付。历史基线和长尾定位保留在 `docs/benchmarks/`，不覆盖旧数据。

## 第一步：快照进程隔离

运行组合增加独立 `snapshot` 进程。OMS consumer 不再构造查询视图、不序列化或写快照。
snapshot 从 `min(durable_seq, oms_applied_seq)` 限定的 WAL 连续前缀重建自己的 reducer，独立完成 view、JSON、fsync 和原子替换。
不复制主消费线程的订单字典，没有向慢快照线程传递全量状态或无限增长的消息队列。
代价是一份额外的有界订单状态及 WAL 读取；当前固定 WAL 不回收，未来回收必须考虑查询投影的恢复前缀。

查询文件明确标记 `query_consistency=durable_prefix`、`snapshot_seq`，可能落后实时 OMS；
`read_model().query_status` 返回消费水位、滞后事件数、快照 worker 存活及故障标记。
`snapshot_written_seq` 只在原子文件发布成功后推进。重启回放不会用较旧前缀替换较新文件，不会再次调用 SDK。
故障只标记 `snapshot_fault`，不设置 EMS integrity fence；完整关停则必须等待查询水位追平，否则报告未完成。

共享 RAM ABI 从 3 升到 4，必须全进程一起重启；持久化 512 字节协议不变。
snapshot 使用 role=9、ready/stop/pause 位=32，保留原生驱动的停止位=16。

验收包含：快照写入被人为阻塞期间 32 单全部执行、OMS/WAL 到达 65 条事实而快照仍为 0；
杀掉快照进程后 OMS 仍处理新增控制事实，重启后查询前缀追平且 SDK 调用数不增加；
模拟快照磁盘异常时故障可见、查询成功水位不推进、执行通道不被封禁。
原生 CTest 9 项和原有双通道回归通过，逐步验收记录保留在本地 `build/acceptance/`。
