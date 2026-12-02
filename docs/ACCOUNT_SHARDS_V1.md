# 固定账户分片 v1

`AccountShardsV1` 是默认关闭的显式组合。通过 `spawn` 创建固定 1/2/4 个进程，
一个资金/风控一致性域对应唯一 owner；禁止在同一组合中重复账户、资金域或 generation。
首个已实现适配器是 `AsyncFileShardFactoryV1`，使用 S06/S07 的异步文件 owner。
这是独立的文件组合资格验证入口，默认 Consumer UDS、mmap 与已有多前端 owner 协议保持原合同。
SDK 依赖在子进程内创建；提供器必须返回 native port、逐次验证执行权的 authority 和停止回报生产者的方法。
没有 SDK 自动发现、登录、授权或自动重发。仓库提供的驱动只使用模拟 SDK。

## 路由和执行权

| 身份或资源 | 规则 |
| --- | --- |
| 账户→资金域 | 部署前固定，禁止共享资金被拆到多个 owner |
| 根目录 | 整个部署使用同一规范化绝对根目录；不是分布式锁命名空间 |
| 稳定 lease | `<root>/<domain>/owner.lease`；独立于 generation 和命令日志文件名 |
| 代次记录 | lease 内同步写入账户/资金域/epoch/generation 的摘要；换代不会跳过旧事实核对 |
| 命令/回报日志 | `<root>/<domain>/<generation>/{commands,events}.emtj`，分别独占 |
| 日志线程 | 子进程主线程唯一 owner，一条固定 Python writer；双向 C++20 SPSC |
| 回报 | 原生 C11 MPSC，由 owner 消费；不从回报线程写 SPSC |
| 计算 | 本资格配置无 compute worker；已有 C++20 MPMC 锁队列实现不变 |

稳定 lease 仅证明同一规范根目录的本机文件排他。不能替代真实 SDK 的 Linux 执行权 fence、
OMS 资金预留、kill switch 或跨主机仲裁。恒真 authority 仅存在于离线 fixture。
非空命令日志或 generation 变更拒绝启动，须先完成持久化核对和受控交接；没有删除 lease 的自动换代 API。

## 端到端额度

每分片 `inflight=1..128`。`offer()` 先预留一个原始额度，再加入有界发送队列。
额度覆盖待发送、部分发送、内核缓冲、子进程待确认、SDK 调用、结果日志和未交付回复。
`poll()` 收到结果不释放额度，只有 `take(ticket)` 将确定结果或 UNKNOWN 交给调用方才释放。
本接口的交付边界是同一 reactor 的调用方；若再接公共 socket，必须由该接入层保留原始额度直至公共回复交付，
不能把 `take()` 当作外部客户端已收到。当前没有宣称公共 UDS 已完成此适配。

私有 socket 继承给子进程，不是可供外部连接的公开认证协议。每帧核对完整账户、资金域、epoch、generation 和 serial。
payload ≤4096 字节，编码帧 ≤8192 字节；每侧最多 `I+2` 待发帧，一个部分发送后缀、一个接收缓冲。
长度头超限时在读取载荷前拒绝。每轮最多 8 次 send、16 次 recv，轮转首个分片；没有隐藏无界请求队列。
UNKNOWN 交付只结束传输记账，不释放业务资金、不清除持久化待核对事实。

## 整机资源合同

默认最多 4 个 owner、8 条 owner/writer 线程；控制器与可选 spawn tracker 另预留 2 进程。
每个 owner 进程额外预留最多 6 条运行库线程，控制器与 tracker 合计预留 8 条：整机 `8N+8`，
默认总进程预算 6、总线程预算 40。Windows 实测每 owner 为 5 条 OS 线程，不能只用两条业务线程代替。
驱动检查采样线程总数是否超出预留；这是资格验证断言，生产硬限制仍需目标主机 cgroup/job 配置。
每分片默认 `I=16`、slot=1024 字节、业务历史 512 新单+16 撤单。
历史不会为了腾位置自动逐出；满额拒绝新命令，持续服务需要后续受控快照/核对/换代合同。

| 有界项 | 启动前整机求和 |
| --- | --- |
| 日志 arena | `Σ I × slot_bytes`；默认上限 8 MiB |
| 应用传输载荷预算 | `Σ 2 × (I+3) × 8196`；默认上限 16 MiB |
| 业务历史 | `Σ (history_capacity+16)`；默认上限 16448 条 |
| 回报 slot | `Σ I` |
| 传输关联 | `2 × Σ I`，发送侧至交付、接收侧至结果发布 |

这些是配置与载荷/条数上限，不是 Python RSS 或内核缓冲的字节级上限。
新依赖提供器若增加线程、计算池、缓存或 SDK 内存，必须重新定档预算。
`psutil` 只加入 ci/tooling 可选依赖并锁定，驱动记录每个实际 PID 的 RSS、线程、CPU、句柄/FD；
不修改主机 affinity、NUMA、cgroup 或其他服务。没有凭逻辑预算声称目标主机资源隔离已通过。

## 故障和关闭

| 故障 | 范围与结局 |
| --- | --- |
| 单 owner 退出/通道断开/身份错位 | 仅封禁该独立分片；未收到结果的票据为 UNKNOWN，保留至调用方取走 |
| 共同控制器退出 | 所有受其控制的连接断开，全部受影响；没有幸存分片的独立可用性保证 |
| 共用磁盘/主机/SDK 服务故障 | 共享资源的故障域，不能仅因进程独立而声称隔离 |
| 旧多前端候选任一受管组件失败 | 保持既有整拓扑封禁；不改成按前端静默切走 |
| 关闭超时 | 禁止新准入，保留子进程和所有权；允许重试 close，不自动 kill 后假称排空 |

正常关闭要求先交付所有票据，然后 STOP→停止回报生产者→owner 排空→writer join→释放 sink/lease→STOPPED→进程 join。
只有确认正常退出后才释放本地进程句柄。`abort(account)` 仅用于明确故障隔离，针对本控制器创建的确切子进程；
不算成功关闭，也不允许自动重启或改投会话。

## 验证入口

```powershell
uv sync --locked --extra ci
uv run --locked --extra ci python -m tools.quality.run_acceptance --suite hybrid_shards --output-dir build/acceptance/shards
uv run --locked --extra ci python -m tools.benchmarks.account_shards --shards 1 2 4 --orders 16 --output build/acceptance/shards/load.json
```

同一账户固定有限突发，所有分片配置一致；输出原始延迟样本、每账户分位数、整机预算、PID 资源和恢复记录数。
热点测试以门闩阻塞一个 SDK，断言另一个账户在 5 秒功能测试期限内完成；此期限不作为生产 SLA。
关闭/崩溃只操作本轮隔离子进程与临时目录。真实 Linux owner 专用 6 GiB systemd 单元测试仍按其原条件补验。
