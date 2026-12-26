# AegisOps：生产级持久化 AI Agent 运行时与线上故障自愈平台 — 完整架构设计与两轮深度 Review 蓝图

> **定位**：面向 **AI Agent / AI 应用后端岗** 与 **传统 Java 高并发后端 / 平台研发岗** 的“一鱼多吃”差异化代表作。
> **核心策略**：**协议接入用标准生态（Spring AI 1.1 + Streamable HTTP MCP），核心持久化运行时与高并发治理层全部 Java 21 自研**；MQ 采用 **Kafka（Claim & Hand-off）+ MySQL/Redis ZSet 精确延迟调度**；直接以《知光知识分享社区（ZG-Community）》作为真实微服务靶场。

---

## 1. 市场调研结论与简历差异化拼图

### 1.1 2025–2026 大厂 JD 交集 vs 校招简历重灾区

| 维度 | 90% 校招同质化简历 | 大厂 AI Agent / 后端核心 JD 诉求 | 本项目（AegisOps）破局点 |
| :--- | :--- | :--- | :--- |
| **业务载体** | 套壳 PDF RAG、聊天机器人、PR/Coding Agent Demo | 真实 B 端/研发效能闭环，具备明确边界、强副作用管控与可量化收益 | 线上变更护航与故障排查自愈，**直接联动《知光社区》真实靶场** |
| **编排模式** | 单纯调用现成 ReAct API，全流程交给 LLM | 懂架构取舍：**确定性流程走 Workflow，探索性推理走 Agent** | **Workflow + ReAct Agent 混合编排**，清晰划定确定性与非确定性边界 |
| **稳定性与容错** | 单机内存状态，宕机丢失，无幂等校验 | **Durable Execution（持久化执行）**、断点续传、人机审批挂起、写操作幂等 | 自研 **Checkpoint + Fencing Token** 状态机 + **Write-Ahead Intent** 防重放副作用 |
| **高并发与成本** | 同步阻塞调 LLM，按 QPS 限流，大日志直塞 Prompt | 高 I/O 并发隔离、**TPM/RPM 双维限流**、跨实例 SSE 断线续传、上下文工程 | **JDK 21 虚拟线程 + JUC 舱壁隔离 + Redis Lua TPM 双阶段预扣 + Redis Streams/PubSub 非阻塞 SSE + Docker 无挂载沙箱** |
| **验证手段** | 本地跑通几个聊天案例，无压测、无评测指标 | **混沌容错压测 + 全链路 Trace + 自动化 Eval 评测闭环** | **自研 Mock LLM 混沌压测服务 + 60+ 靶场故障/攻击 Eval 黄金测试集** |

### 1.2 与《知光知识分享社区》的零重叠互补矩阵

| 技术栈 | 项目一：知光社区（短链路 · 高 QPS · 最终一致） | 项目二：AegisOps（长链路 · 高 I/O · 强韧性状态机） |
| :--- | :--- | :--- |
| **JUC / Java 并发** | 256 分段锁 single-flight 防缓存击穿 | **DAG 并行工具扇出/扇入、线程池舱壁隔离、JDK 21 虚拟线程与 HikariCP 信号量保护、级联取消** |
| **Redis** | BitMap 分片判重、ZSet 排行、三级缓存、常规令牌桶 | **两阶段滑动窗口告警聚合 Lua、TPM/RPM 双阶段预扣+校准 Lua、Redis Streams + Pub/Sub 非阻塞 SSE 续传、分布式租约与写幂等锁** |
| **消息队列（Kafka）** | 点赞明细 500 条/批合并落库、Canal/OutBox | **Claim & Hand-off 异步调度（杜绝 Rebalance）、MySQL+Redis ZSet 精确延迟重试与审批超时升级、异步 Trace/Eval 管道** |
| **系统复杂度焦点** | 热点行锁、缓存一致性、读扩散/写扩散 | **持久化状态机（Checkpoint）、脑裂防写（Fencing Token）、确定性 `(step_seq, sub_key)` 分支 Replay、Streamable HTTP MCP、Docker 无挂载沙箱、Guardrail 与 Eval** |

---

## 2. 端到端架构与状态流转

```mermaid
flowchart TD
    subgraph Target ["真实微服务靶场 (知光社区 ZG-Community)"]
        ZG_APP["知光应用实例 + 日志"]
        ZG_PROM["Prometheus / 告警源"]
        ZG_INFRA["MySQL / Redis / Kafka"]
        ZG_DEPLOY["发布/灰度配置中心 Mock"]
    end

    subgraph MCP_Layer ["标准协议适配层 (Spring AI 1.1 Streamable HTTP MCP)"]
        MCP_OBS["Observability 工具组 (指标/日志查询)"]
        MCP_DB["Infra-Diag 工具组 (慢SQL/锁/Redis/Lag)"]
        MCP_ACT["Action 工具组 (幂等回滚/限流/切流)"]
    end

    subgraph Control ["接入与治理层 (Java 21 + Spring Boot 3.4)"]
        INGEST["告警接入 Gateway"]
        DEDUP["Redis Lua 两阶段滑动窗口聚合"]
        SSE_GW["非阻塞 SSE 网关 (Streams + PubSub)"]
        APPROVE["人工审批 API (Outbox/Reconciler 唤醒)"]
    end

    subgraph Runtime ["自研 Durable Agent Runtime (Worker 集群)"]
        MQ_IN["Kafka: agent.incident.dispatch (Claim & Hand-off)"]
        WF_ENGINE["混合编排状态机 (Workflow + ReAct Loop)"]
        CONC["JUC DAG 并行调度 + 舱壁隔离 + 虚拟线程"]
        LLM_GOV["LLM 治理层 (Spring AI internalToolExecution=false + TPM Lua + Fallback)"]
        GUARD["Policy Guard + 死循环熔断 + Write-Ahead 幂等"]
        SANDBOX["Docker 预热安全沙箱池 (putArchive + tmpfs 零挂载)"]
    end

    subgraph Storage ["状态真相源与异步观测面"]
        MYSQL_CP["MySQL: agent_run / checkpoint / step_log / approval"]
        REDIS_CORE["Redis: Lease / TPM桶 / Streams / ZSet延迟"]
        MQ_TRACE["Kafka: agent.trace.events"]
        EVAL["异步可观测落库 + 离线 Eval 评测引擎"]
    end

    ZG_PROM --> INGEST --> DEDUP --> MQ_IN --> WF_ENGINE
    WF_ENGINE --> CONC
    WF_ENGINE --> LLM_GOV
    WF_ENGINE --> GUARD
    WF_ENGINE <--> MYSQL_CP
    WF_ENGINE <--> REDIS_CORE
    CONC --> MCP_OBS
    CONC --> MCP_DB
    CONC --> SANDBOX
    GUARD --> MCP_ACT
    MCP_OBS --> ZG_APP
    MCP_OBS --> ZG_PROM
    MCP_DB --> ZG_INFRA
    MCP_ACT --> ZG_DEPLOY
    WF_ENGINE --> MQ_TRACE --> EVAL
    REDIS_CORE --> SSE_GW
    APPROVE --> MYSQL_CP
    APPROVE --> MQ_IN
```

---

## 3. 分阶段落地路线图

| 阶段 | 目标与交付物 | 关键验证里程碑 |
| :--- | :--- | :--- |
| **Phase 1：最小闭环 MVP + Mock LLM 先行** | 多模块 Maven 骨架 + `aegis-common` + MySQL 4 表 DDL + **`aegis-mock-llm` 先行落地** + `aegis-mcp-target` (Streamable HTTP MCP) + `aegis-runtime` (`internalToolExecutionEnabled=false` 混合编排引擎 + PolicyGuard + 确定性幂等键) | 零外部费用跑通端到端集成测试（正常诊断、L2 高危拦截挂起、死循环熔断、间接 Prompt 注入防线） |
| **Phase 2：Durable Runtime 内核** | MySQL 4 表持久化、Checkpoint 与确定性 `(step_seq, sub_key)` 分支 Replay、Lease 租约 + `epoch` Fencing Token、Write-Ahead 写幂等、Human-in-the-Loop 挂起与 Outbox/Reconciler 唤醒 | `kill -9` 进程强杀后断点恢复率 100%，零重复 LLM 扣费、零重复写动作 |
| **Phase 3：高并发与治理层** | JUC DAG 并行与舱壁隔离 + 虚拟线程（HikariCP 信号量保护 + JFR 零 Pinning）；Redis Lua（两阶段告警聚合 + TPM 双阶段预扣）+ Streams/PubSub 非阻塞跨实例 SSE；Kafka Claim & Hand-off + MySQL/Redis ZSet 延迟调度 + Trace 管道；Docker 预热只读零挂载沙箱池 | 双实例断网重连 SSE 零丢事件、告警风暴聚合、沙箱硬隔离演练 |
| **Phase 4：压测、Eval 与展示层** | Mock LLM 混沌故障注入 + 6 组对照压测（JMeter/JUnit5）；60+ 靶场故障 Eval 评测集；极简前端单页演示 + 完整 ADR 文档 | 输出可复现压测报告、JFR 报告、Eval 报告与双版本简历 STAR 数据 |

---

## 4. 两轮深度 Review 排雷总清单（开发铁律）

### 第一轮（P7/P8 架构设计排雷）
- **R1 崩溃双写窗口**：写操作必须采用 **Write-Ahead Intent**（调用前落 `DISPATCHING` + 确定性 `idempotency_key`），恢复遇 `DISPATCHING` 先反查下游状态。
- **R2 GC 暂停脑裂**：引入 MySQL 单调递增 **`epoch`（Fencing Token）**，所有 Checkpoint / 状态转移 / SSE 事件写入携带并校验 `epoch`。
- **R3 TPM 预扣泄漏**：分钟级 TPM 桶自然过期，任务级累计 Budget 由定时对账任务按 `agent_step_log` 真实值修正。
- **R4 Docker 沙箱性能与逃逸**：`ArrayBlockingQueue` 预热池用完即毁 + `--network=none --read-only --pids-limit=64 --cap-drop=ALL` + 硬超时强杀。
- **R5 间接 Prompt 注入**：`<untrusted_log_data>` 边界隔离 + Schema 强校验 + 独立于 LLM 的代码级 Policy Guard 与人工审批。
- **R6 虚拟线程 Pinning**：自研同步块全面使用 `ReentrantLock`，JFR 实测 `jdk.VirtualThreadPinned` 归零。
- **R7 防过度设计质疑**：沉淀 5 篇 ADR 文档讲清每个组件替代方案的失效临界点。

### 第二轮（实现级与分布式边界排雷）
- **D1 Kafka Rebalance 灾难**：采用 **Claim & Hand-off**（Kafka 平台线程毫秒级抢租约移交本地异步执行器并立刻 ack，宕机由 MySQL Lease + Reconciler 兜底）。
- **D2 Lettuce 共享连接阻塞**：禁止每 SSE 连接独占 `XREAD BLOCK`，改为 **Redis Streams 持久化 + 单共享 Pub/Sub 唤醒 + 非阻塞 `XRANGE` 增量拉取**。
- **D3 双写静默丢单**：审批唤醒同事务写 `RESUMING` + Reconciler 扫表兜底；Redis 告警聚合先短 TTL `PENDING`，DB 落库后再续期 60s 窗口。
- **D4 Spring AI 黑盒夺权**：显式设置 `internalToolExecutionEnabled(false)`，MCP 采用 **Streamable HTTP** (`spring.ai.mcp.server.protocol=STREAMABLE`)。
- **D5 虚拟线程压垮 HikariCP**：严禁 `@Transactional` 内执行 LLM/MCP/Docker I/O，DB 访问入口叠加信号量保护连接池。
- **D6 Windows Docker Bind Mount 坑**：放弃宿主机路径挂载，改用 Docker API `putArchive` 内存 tar 流注入容器 `/tmp` (tmpfs)。
- **D7 并行工具 Replay 乱序**：用主线程扇出前预分配的确定性 **`(step_seq, sub_key)`** 寻址，支持子分支级增量断点续传。
- **D8 Mock LLM 前置**：Phase 1 先行落地 `aegis-mock-llm`，全程零费用确定性回归。
