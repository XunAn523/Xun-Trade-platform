# C++20 日志双向 SPSC 通道

S03 的 `xuntrade::JournalChannel` 只管理原生内存传输，不执行日志 I/O、SDK 调用或业务核对。
接口见 [journal_channel.hpp](../native/include/xuntrade/journal_channel.hpp)。
S04 已提供 Python 绑定与固定写者；交易 owner 集成属于后续 S06。
不能直接把本通道票据当作持久化日志记录。

## 固定角色与容量

创建线程固定为 owner；另一线程执行一次 `bind_writer`。请求 SPSC 的生产者为 owner，
消费者为 writer；确认 SPSC 的生产者为 writer，消费者为 owner。线程角色不可迁移或重新绑定。
请求 generation 必须与通道构造值一致。进程身份检查禁止 fork 后使用继承通道；新进程创建新通道。

| 参数 | 默认 | 限制 |
| --- | ---: | --- |
| inflight | 256 | 1..4096；两个队列的有效容量均等于此值 |
| slot_bytes | 16384 | 1..1048576；每个槽位固定预分配 |
| record_limit | 4096 | 1..1048576；所有在途描述符的记录总量 |
| byte_limit | 4194304 | 1..67108864；所有在途载荷的字节总量 |
| generation | 1 | 非零 uint64 |

`inflight * slot_bytes <= 64 MiB`。这些是单通道上限，整机多通道预算由后续 S08 组合管理。
队列只传递固定 POD 描述符，载荷独立复制到预分配池；正常发布、取走、确认和回收不会扩容。
这里只计载荷字节，不能把 byte_limit 当作包含队列、元数据、Python 及进程历史的 RSS 限制。

## 所有权与结局

1. `try_submit` 校验整个请求的槽位、记录及字节额度后复制并发布，满额返回空值；非法身份抛异常。
2. writer 用 `try_receive` 取得一个请求，载荷 span 仅在该 writer 的 `complete` 成功前有效。
   当前实现 writer 同时持有一个描述符，一描述符可包含多条记录；不得取走第二个请求。
3. `complete` 发布 durable / unknown / not_written。durable 必须有匹配记录数的非零连续 LSN 范围；
   错误票据、generation、状态或范围不改变所有权。journal 身份由通道保留，写者不能改投别的 journal。
4. owner 先 `peek_completion` 处理业务，再 `acknowledge`；只 peek 不回收额度。
   ACK 释放传输额度，不释放业务资金预留或未知结局核对条目。

队列容量从在途上限推导，因此 writer 不需要等待 owner 才能发布已拥有请求的确认：
当 writer 持有一个请求时，最多只有 `I - 1` 个其他确认占槽。仍使用 try 操作，失败保留当前所有权。
阶段计数按每槽观察，满足 `P + Q + W + C <= I`，不是多个原子值的同时全局快照。
queued 包含即将执行 release 发布的短暂阶段，不能用这个诊断计数代替真实队列可读判断。

## 等待与关闭

两方向各有一个二值信号量和原子唤醒标记。通知合并，轮询不会积累无界信号量额度；
消费唤醒标记使用 acquire/release exchange，再检查队列，覆盖发布与休眠交错。
等待上限 0..60000 ms。队列本身与内核等待分开；不宣称整个通道、复制或睡眠路径为 wait-free。

关闭顺序为 owner `request_close` → writer 排空请求并 `stop_writer` → owner 处理并 ACK 所有确认
→ **调用方 join 外部 writer 线程** → owner `finalize_close`。尚有确认或 writer 未停止时 finalize 返回 false。
空通道从未绑定 writer 时可以直接关闭。析构前必须停止所有访问，不能靠析构强行停止外部线程。
线程停止标记不替代 join；调用者必须保证线程确实返回后才销毁通道。

## 依赖与复验

采用 [rigtorp/SPSCQueue](https://github.com/rigtorp/SPSCQueue)，锁定完整 SHA、源文件哈希及 MIT 许可证见
[依赖清单](../native/third_party/dependencies.json)。无本地补丁。构建检查 size_t、uint64、uint8 和 bool 原子类型
在目标平台可无锁操作；上游的原子协议保证不扩展为整个交易系统的延迟保证。

```bash
python tools/quality/check_native_dependencies.py
cmake -S . -B build/cmake -DCMAKE_BUILD_TYPE=Release
cmake --build build/cmake --config Release
ctest --test-dir build/cmake -C Release --output-on-failure
python -m tools.quality.run_native_sanitizers --sanitizer address --output-dir build/acceptance/S03/asan --cmake /path/to/cmake
python -m tools.quality.run_native_sanitizers --sanitizer thread --output-dir build/acceptance/S03/tsan --cmake /path/to/cmake --disable-aslr
```

最后一行的 `--disable-aslr` 只用于本机 WSL 的 TSan 地址映射兼容，借助 `setarch -R` 影响测试子进程，
不修改宿主机 sysctl。两个 sanitizer 独立构建，原始失败与复验均保留；其耗时不用于性能结论。

## S04 Python 固定写者

`xuntrade_omsems.journal_channel` 强制加载原生 API v1；缺少扩展或旧扩展没有新接口时失败，不启用 Python 队列兜底。
CPython 绑定在持有 GIL 时校验并复制 bytes，原生等待释放 GIL；成功票据的 Python 对象在发布前分配，
避免“已入队但返回值分配失败”掩盖提交。接收对象分配失败时，该请求按 not_written 收尾；确认转换失败不 ACK。

`xuanling_tradecore.persistence.async_journal_v1.AsyncJournalV1` 接受固定的 1..64 个 journal/sink 映射，
创建一个固定 Python 写者。通用模块不导入 legacy；`compatibility.file_journal_sink.FileJournalSink`
唯一负责同步 FileJournal 适配。没有嵌套 GroupCommit 工作线程，不改变旧日志文件格式。

```python
from pathlib import Path
from xuanling_tradecore.compatibility.file_journal_sink import FileJournalSink
from xuanling_tradecore.persistence.async_journal_v1 import AsyncJournalV1, JournalEntryV1

with FileJournalSink(Path("isolated-test.emtj")) as sink:
    journal = AsyncJournalV1({1: sink})
    assert journal.wait_ready()
    ticket = journal.try_submit(1, (JournalEntryV1("CALL_STARTED", "example", "trace", "a" * 64),))
    results = []
    journal.close(handler=results.append)
    assert ticket is not None and results[0].outcome == 0
```

这是文件组件示例，不包含 SDK 执行权或交易发送。`try_submit` 返回票据仅表示发布；
None 表示本次未准入（未准备好或容量不足），明确的输入/身份错误抛异常。
每批 1..1024 条不可变 `JournalEntryV1`，生产者 JSON 临时缓冲受 slot_bytes/剩余字节约束；
字段最多 4096 个字符，实际 FileJournal 可拒绝超过其 UTF-8 帧上限的记录。

`drain_completions(handler, limit=64)` 在单轮预算内逐个调用 owner handler，返回后才 ACK。
handler 抛异常则该确认保留；上层 handler 必须幂等，不能在产生副作用后依赖重复调用恢复。
outcome 0 是同步成功，1 是尝试写入后的未知结果，2 是未调用 sink；后两者不能解锁交易执行。
一个 sink 失败后该通道停止新准入，尚未执行的请求以 not_written 排空，不自动重启或重试。

`close(timeout_seconds=2, handler=...)` 停止准入、join 写者、处理确认、完成关闭。
不提供 handler 且仍有确认时关闭报错，调用方可以处理后重试。写者超时则保留线程、载荷、sink 和文件租约，
之后恢复并重试关闭；适配器拒绝关闭仍被写者使用的文件。sink 资源仍归调用方所有，AsyncJournal 不擅自关闭它。
显式关闭是解释器正常退出前的应用责任，daemon 属性不构成自动排空或崩溃持久性承诺。
