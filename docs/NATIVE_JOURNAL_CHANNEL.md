# C++20 日志双向 SPSC 通道

S03 的 `xuntrade::JournalChannel` 只管理原生内存传输，不执行日志 I/O、SDK 调用或业务核对。
接口见 [journal_channel.hpp](../native/include/xuntrade/journal_channel.hpp)。
Python 写者与 owner 集成属于后续 S04/S06，不能直接把本通道票据当作持久化日志记录。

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
