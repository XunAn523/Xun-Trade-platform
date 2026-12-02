# XunTradeOMSEMS 文档中心

本目录包含 XunTradeOMSEMS 当前架构、优化决策、验证报告，以及按“设计 → 契约 → 运行 → 验收 → 汇报”组织的专题资料。
TradeCore、`xuanling_tradecore` 与 `emt_gateway` 名称继续用于既有模块、协议和历史材料。

## 当前项目入口

| 文档 | 用途与状态 |
| --- | --- |
| [项目 README](../README.md) | 产品能力、安装、自检和运行范围 |
| [混合架构](HYBRID_ARCHITECTURE.md) | 当前代码的语言边界、计算约束和部署能力 |
| [高并发低延迟优化方案](LOW_LATENCY_OPTIMIZATION.md) | 已选混合式方案 A；实施步骤、资源与确认合同、待定参数和验收要求 |
| [代码修改实施清单](HYBRID_IMPLEMENTATION_PLAN.md) | S00 至 S10 的修改模块、新增文件、接口合同、前置条件和交付范围 |
| [逐步验收文档](HYBRID_STEP_ACCEPTANCE.md) | 各步骤测试场景、通过条件、现有与待新增命令、证据模板 |
| [验证报告](VALIDATION.md)与[原始记录](benchmarks/) | 本仓库已执行的检查、实测结果及未完成验收 |

方案 A 已确定日志 SPSC、回报 MPSC 和计算有界 MPMC 锁队列的组合；新增日志通道尚待实施。
下方专题文档中的历史完成状态、旧运行路径和性能目标不能直接视为本仓库现状，使用时应对照代码与当前验证报告。

```text
docs/
├─ 01-架构与定档/             领域边界、专题架构与历史实施材料
├─ 02-接口与数据/             协议、EMT 覆盖矩阵、订单账本与 OMS 数据模型
├─ 03-部署运维与可观测性/     配置、Linux/SDK、审计告警与故障处置
├─ 04-测试验收与性能/         验收规范、EMT 性能、OMS 容量与实测报告
└─ 05-项目汇报与图表/         汇报稿、Mermaid 源图与可复用图片
```

## 专题与历史设计阅读顺序

| 顺序 | 文档 | 用途 |
| --- | --- | --- |
| 1 | [项目需求与边界](./01-架构与定档/01-项目需求与边界.md) | 明确产品范围、非目标和 fail-closed 边界。 |
| 2 | [总体架构设计](./01-架构与定档/02-总体架构设计.md) | 了解 TradeCore 组件、账户 lane、命令与回调主链路。 |
| 3 | [模块化实施方案](./01-架构与定档/04-OMS-EMS-Adapter-PaperBroker模块化实施方案.md) | OMS/EMS/Adapter 的既有模块合同与实施背景；当前状态参照项目入口。 |
| 4 | [当前版本完善与统一验收路线](./01-架构与定档/06-当前版本完善与统一验收路线.md) | 以完整功能包为单位收口代码，再统一执行测试、故障演练与压测。 |
| 5 | [F0 质量基线与证据契约](./01-架构与定档/07-F0质量基线与证据契约.md) | 严格类型范围、历史类型债务、敏感扫描与 F 包统一 evidence manifest。 |
| 6 | [F1 mmap Journal 恢复与合并规范](./01-架构与定档/08-F1-mmap-Journal恢复与合并规范.md) | 可信前缀、MergeManifestV2、对账与 fail-closed gate。 |
| 7 | [当前未实施功能与优化收口路线](./01-架构与定档/10-当前未实施功能与优化收口路线.md) | 查看 R1、性能候选、外部 Adapter 与高可用的待执行范围和统一验收顺序。 |
| 8 | [港股本地券商接入与多市场 OMS-EMS 实施方案](./01-架构与定档/11-港股本地券商接入与多市场OMS-EMS实施方案.md) | 明确港股 Adapter、通用 OMS、PostgreSQL V2 migration 与 A/HK 隔离部署方案。 |
| 9 | [QMT Windows 边缘适配定档](./01-架构与定档/16-QMT-Windows边缘适配定档.md) | QMT 与 EMT 同层 `BrokerAdapter` 的 Linux/Windows 桥接，以及 QMT 内置 Python Native Engine、恢复、性能与验收边界。 |
| 10 | [QMT Adapter 未完成能力开发、实施与验收计划](./01-架构与定档/17-QMT-Adapter未完成能力开发实施与验收计划.md) | 将 QMT P0–P4 尚未实现项拆为代码交付、集中验收、C0–C13/R0–R8/H0–H4 穿透时间与证据归档。 |
| 11 | [接口与协议规范](./02-接口与数据/01-接口与协议规范.md) | 确认请求、回执、事件、错误与幂等语义。 |
| 12 | [EMT 交易与账户接口全覆盖矩阵](./02-接口与数据/02-EMT交易与账户接口全覆盖矩阵.md) | 确认 EMT API `2.27.0` 的能力、权限和验收边界。 |
| 13 | [ConsumerGateway V2 上游策略联调接口规范](./02-接口与数据/06-ConsumerGatewayV2上游策略联调接口规范.md) | 策略数据面、账户/策略 binding、多 Adapter 路由、cursor、受控凭据配置面与当前实施缺口。 |
| 14 | [Adapter 配置控制面实施与上游联调方案](./02-接口与数据/07-Adapter配置控制面实施与上游联调方案.md) | 将账号/密码/交易地址的 mTLS+JWE 控制面拆解为 TradeCore 本体模块、状态机、部署拓扑、联调和集中验收。 |
| 15 | [五项收口开发与验收计划](./01-架构与定档/18-五项收口开发与验收计划.md) | Consumer→EMS→Adapter、生产控制面、性能、Consumer 事件、QMT/生命周期/灾备的分阶段代码修改与集中验收基线。 |
| 16 | [配置与部署规范](./03-部署运维与可观测性/01-配置与部署规范.md) | 准备受控 Linux 部署、密钥、目录和服务配置。 |
| 17 | [测试与验收规范](./04-测试验收与性能/01-测试与验收规范.md) | 进入 SDK 探针、性能压测与故障演练前的统一门禁。 |
| 18 | [统一压测口径定档标准](./04-测试验收与性能/05-统一性能压测标准.md) | 跨项目 OMS/EMS/策略/执行的最终测量边界、有效性门禁、统计规则、稳定性与故障合同、归档模板；TradeCore/EMT 为参考 profile。 |
| 19 | [国金大 QMT 受限后的桥接替代方案](./01-架构与定档/19-国金大QMT内置Python受限后的桥接替代方案.md) | 记录 MiniQMT 停用后的命名共享内存候选、升级版 DISARMED 探针、持久化与恢复边界；尚未实施或验收。 |

## 按主题查找

| 分类 | 核心内容 |
| --- | --- |
| [01-架构与定档](./01-架构与定档/) | 信号下单/回调专用架构、OMS/EMS 分层、Kungfu 参考约束、当前版本完善/统一验收路线及 F0 质量基线。 |
| [02-接口与数据](./02-接口与数据/) | 协议、86/69 EMT 覆盖矩阵、订单账本、OMS 数据结构和 PostgreSQL ER 图。 |
| [03-部署运维与可观测性](./03-部署运维与可观测性/) | Linux CPython 3.10 与 SDK 兼容性、配置、审计告警、故障处置。 |
| [04-测试验收与性能](./04-测试验收与性能/) | EMT C0–C7 链路、499 burst、OMS TPS/QPS、容量上限和验收证据。 |
| [05-项目汇报与图表](./05-项目汇报与图表/) | 汇报文本、可编辑 Mermaid 图代码、PNG 图表；第三方 PPT 参考仅本地保存，不提交仓库。 |

## 权威性与维护规则

1. EMT 官方 SDK、券商下发的 SDK 包、账户权限与运行时 capability report 高于设计文字；发现差异时先停止相关能力，再更新矩阵和验收记录。
2. 当前实现事实对照代码与 `HYBRID_ARCHITECTURE.md`，已选优化设计以 `LOW_LATENCY_OPTIMIZATION.md` 为准，已执行验证以 `VALIDATION.md` 及对应原始记录为准。专题目录继续提供领域、接口和运维合同；发现与当前实现的差异时显式记录，不能用旧完成状态覆盖新证据。
3. 协议字段只能新增 optional 字段；涉及副作用、权限、恢复、持久化、可观测性或告警的变更，必须同步更新设计、测试和运维文档。
4. C++20 计算层与离线文件 journal 支持 Windows x64 / Linux x64；EMT SDK 集成继续遵守 Linux x86_64、CPython 3.10 和现场条件。Windows 组件验证不能替代 Linux SDK 或生产性能验收，历史 Windows 模拟盘记录不构成当前发布结论。

## 外部依据

- [EMT API 2.27.0 文件目录](https://emt.eastmoneysec.com/api/help/files.html)
- [EMT TraderApi](https://emt.eastmoneysec.com/api/help/classEMT_1_1API_1_1TraderApi.html)
- [EMT TraderSpi](https://emt.eastmoneysec.com/api/help/classEMT_1_1API_1_1TraderSpi.html)
- [EMT API FAQ](https://emt.eastmoneysec.com/docs/EMT_API/md_input_EMTAPI_FAQ.html)
