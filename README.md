# AegisOps — 生产级持久化 AI Agent 运行时与线上故障自愈平台

> **技术栈**：Java 21 · Spring Boot 3.4.5 · Spring AI 1.1.2 · Streamable HTTP MCP · JUC / Virtual Threads · MySQL 8 · Redis 8 (Lua / Streams / ZSet) · Kafka 3.9 · Docker Sandbox
> **架构理念**：**协议接入用标准生态（Spring AI + MCP），核心持久化运行时与高并发治理层全部 Java 21 自研**；以《知光知识分享社区（ZG-Community）》微服务为真实故障靶场。

---

## 核心工程亮点与实测数据（全部可一键 `mvn test` 复现）

| 能力维度 | 核心实现 | 本机实测量化结果 |
| :--- | :--- | :--- |
| **高 I/O 并发模型** | JDK 21 虚拟线程 + `Semaphore` 并发背压舱壁 | 200 并发（150ms TTFT）吞吐 **98.4 → 1265.8 req/s（+12.86×）** |
| **DAG 并行工具降级** | `CompletableFuture` 扇出 + 单工具超时降级 | 5 路（含 1 路 1200ms 慢故障）P95 **1572ms → 265ms（-83.1%）** |
| **告警风暴聚合** | Redis Lua 两阶段滑动窗口（防 DB 写失败丢单） | 200 并发同源风暴 **200 → 1**，节省 **99.5%** 无效 LLM 开销 |
| **TPM/RPM 双阶段限流** | Redis Lua 预扣 + 真实 `usage` 幂等多退少补 | 100 并发突发超发误差 **0%**，校准后精确回归 **4500/4500** |
| **Durable 崩溃恢复** | MySQL 4 表 + `epoch` Fencing Token + Write-Ahead 反查 | 10 轮 `kill -9`（含 R1 回滚崩溃窗口）恢复率 **100%**，重复 LLM=**0**，双回滚=**0** |
| **跨实例非阻塞 SSE** | Redis Streams + 单共享 Pub/Sub + 非阻塞 `XRANGE` | 20 并发断网 `Last-Event-ID` 补发 **60/60（丢失率 0%）** |
| **异步调度与沙箱** | Kafka Claim & Hand-off + ZSet 延迟重试 + Docker 零挂载预热池 | 杜绝 Rebalance 风暴；`putArchive`+`tmpfs` 零宿主机挂载、用完即毁 |
| **Golden Eval 评测** | 8 大类 × 8 条 = **64 条**靶场故障与 Prompt 注入对抗用例 | 综合通过率 **64/64（100%）**，未授权高危写操作 **0 次** |

---

## 项目模块结构

```text
AegisOps/
├── docs/                  # 面向学习的完整文档体系（蓝图、4 阶段代码笔记、测试报告、ADR、简历 STAR）
├── aegis-common/          # 纯 Java 21 领域契约、显式状态机枚举、Canonical JSON 确定性幂等键工具
├── aegis-mock-llm/        # OpenAI 兼容 Mock LLM Server（端口 18081：JSON/SSE/ToolCall/TTFT/429 混沌注入）
├── aegis-mcp-target/      # Spring AI 1.1 Streamable HTTP MCP Server（端口 18082：知光社区靶场 7 工具）
├── aegis-runtime/         # 自研 Durable Agent 运行时内核 + 治理层 + 极简单页控制台（端口 18080）
└── docker-compose.yml     # 隔离端口一键启动 MySQL(3307) / Redis(6380) / Kafka(9094)
```

---

## 快速启动与体验

### 1. 一键运行全量 31 项自动化测试（含 6 组基准压测 + 64 条 Golden Eval + 真实 Redis/Kafka 测试）
```powershell
$env:JAVA_HOME="D:\work_software\Java\jdk-21"
& "D:\work_software\JetBrains\IntelliJ IDEA Community Edition 2025.2.5\plugins\maven\lib\maven3\bin\mvn.cmd" test
```

### 2. 启动单页可视化控制台（支持一键故障演练、人工审批挂起/恢复与 SSE 断线续传调试）
依次启动 `MockLlmApplication (18081)` → `McpTargetApplication (18082)` → `AegisRuntimeApplication (18080)`（需先启动 MySQL 或 `docker compose up -d`），浏览器访问：
- 控制台首页：`http://localhost:18080/`
- 同步诊断：`POST http://localhost:18080/api/v1/incidents/diagnose`
- 异步告警接入：`POST http://localhost:18080/api/v1/incidents/ingest`
- 跨实例 SSE 续传：`GET http://localhost:18080/api/v1/runs/{runId}/stream`（支持 `Last-Event-ID`）
- 人工审批唤醒：`POST http://localhost:18080/api/v1/approvals/{approvalId}/approve|reject`

---

## 《AegisOps 生产级持久化 AI Agent 深度实战手册》（4 卷 21 篇保姆级源码专栏）

> 面向零 Agent 基础、拥有少量 Java / Spring Boot / MySQL / Redis 基础的学习者：按**一课一核心主题**细粒度拆解，每篇均含**零基础报文/原理补课 + 完整源码逐行精读 + 真实请求沙盘推演 + 小白必卡 5 问 FAQ + IDEA 断点实操 + 面试话术**。

- **导读与第一卷：工程地基与 AI 协议层（4 篇）**
  - [00-全书导读与学习地图](docs/handbook/00-全书导读与学习地图.md)
  - [01-Maven多模块工程与系统全貌](docs/handbook/01-Maven多模块工程与系统全貌.md)
  - [02A-大模型ToolCalling底层原理与SpringAI源码接管](docs/handbook/02A-大模型ToolCalling底层原理与SpringAI源码接管.md)
  - [02B-StreamableHTTP-MCP协议全链路与动态工具发现源码](docs/handbook/02B-StreamableHTTP-MCP协议全链路与动态工具发现源码.md)
- **第二卷：自研 Agent 大脑、JDK 21 并发与安全护轨（5 篇）**
  - [03A-Agent编排零基础原理-ReAct循环与全链路沙盘推演](docs/handbook/03A-Agent编排零基础原理-ReAct循环与全链路沙盘推演.md)
  - [03B-HybridAgentEngine核心源码787行逐段精读](docs/handbook/03B-HybridAgentEngine核心源码787行逐段精读.md)
  - [03C-JDK21虚拟线程-Pinning防护与并发超时降级源码精讲](docs/handbook/03C-JDK21虚拟线程-Pinning防护与并发超时降级源码精讲.md)
  - [04A-Agent安全攻防-间接Prompt注入与PolicyGuard硬护轨源码拆解](docs/handbook/04A-Agent安全攻防-间接Prompt注入与PolicyGuard硬护轨源码拆解.md)
  - [04B-确定性幂等算法-CanonicalJSON规范化与RunStatus显式状态机](docs/handbook/04B-确定性幂等算法-CanonicalJSON规范化与RunStatus显式状态机.md)
- **第三卷：MySQL 持久化内核、Redis 高阶治理与异步安全底座（10 篇）**
  - [05A-MySQL持久化状态机建模-4张核心表与复合索引](docs/handbook/05A-MySQL持久化状态机建模-4张核心表与复合索引.md)
  - [05B-分布式租约-心跳续期与FencingToken防脑裂源码全解析](docs/handbook/05B-分布式租约-心跳续期与FencingToken防脑裂源码全解析.md)
  - [05C-确定性增量Replay与R1崩溃窗口Write-Ahead自愈全拆解](docs/handbook/05C-确定性增量Replay与R1崩溃窗口Write-Ahead自愈全拆解.md)
  - [05D-人工审批同事务唤醒与DurableReconciler后台自愈引擎](docs/handbook/05D-人工审批同事务唤醒与DurableReconciler后台自愈引擎.md)
  - [06A-RedisLua零基础入门与两阶段告警风暴聚合全源码拆解](docs/handbook/06A-RedisLua零基础入门与两阶段告警风暴聚合全源码拆解.md)
  - [06B-LLM双阶段TPM与RPM原子限流全源码拆解](docs/handbook/06B-LLM双阶段TPM与RPM原子限流全源码拆解.md)
  - [06C-跨实例非阻塞分布式SSE网关-RedisStreamSseBroker逐行精读](docs/handbook/06C-跨实例非阻塞分布式SSE网关-RedisStreamSseBroker逐行精读.md)
  - [07A-Kafka-ClaimAndHandOff异步调度与Trace旁路源码拆解](docs/handbook/07A-Kafka-ClaimAndHandOff异步调度与Trace旁路源码拆解.md)
  - [07B-RedisZSet精确延迟重试调度器与FullJitter防惊群](docs/handbook/07B-RedisZSet精确延迟重试调度器与FullJitter防惊群.md)
  - [07C-Docker零挂载安全沙箱池-8重内核隔离与大日志分流](docs/handbook/07C-Docker零挂载安全沙箱池-8重内核隔离与大日志分流.md)
- **第四卷：混沌评测、真机联调与大厂面试通关（2 篇）**
  - [08-混沌压测-64条Eval与DeepSeek真机联调](docs/handbook/08-混沌压测-64条Eval与DeepSeek真机联调.md)
  - [09-AegisOps面试问答全集(qa-aegisops)](docs/handbook/09-AegisOps面试问答全集(qa-aegisops).md)

---

## 研发过程记录与架构决策（ADR）

- [00-项目蓝图与两轮深度Review](docs/00-项目蓝图与两轮深度Review.md)
- [01-架构与模块导读](docs/01-架构与模块导读.md)
- [02-Phase1-代码解析笔记](docs/02-Phase1-代码解析笔记.md) · [03-Phase1-测试与验证报告](docs/03-Phase1-测试与验证报告.md)
- [04-Phase2-代码解析笔记](docs/04-Phase2-代码解析笔记.md) · [05-Phase2-测试与验证报告](docs/05-Phase2-测试与验证报告.md)
- [06-Phase3-代码解析笔记](docs/06-Phase3-代码解析笔记.md) · [07-Phase3-测试与验证报告](docs/07-Phase3-测试与验证报告.md)
- [08-Phase4-压测与Eval量化报告](docs/08-Phase4-压测与Eval量化报告.md)
- [09-简历STAR终版与大厂面试通关手册](docs/09-简历STAR终版与大厂面试通关手册.md)
- [10-源码级DeepReview与加固闭环记录](docs/10-源码级DeepReview与加固闭环记录.md)
- **架构决策记录（ADR）**：[ADR-001](docs/adr/ADR-001-技术选型与控制权边界.md) · [ADR-002](docs/adr/ADR-002-持久化状态机与防脑裂设计.md) · [ADR-003](docs/adr/ADR-003-高并发治理与跨实例SSE架构决策.md) · [ADR-004](docs/adr/ADR-004-可观测压测与Eval评测体系设计.md)
