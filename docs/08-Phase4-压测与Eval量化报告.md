# 08 - Phase 4 基准压测与 64 条 Golden Eval 量化报告（全部可复现）

> **原则声明**：以下全部数据均在本机通过 JUnit 5 自动化测试套件真实运行实测产出，**零估算、零编造**，任何人都可通过同一条 `mvn test` 命令 100% 复现。

---

## 一、运行环境与一键复现命令

- **硬件/OS**：Windows 11 · JDK 21.0.9 LTS · Spring Boot 3.4.5 · Spring AI 1.1.2
- **中间件实测底座**：真实独立进程 **Redis 8.10.2**（动态隔离端口）、真实嵌入式 **Apache Kafka Broker**（`@EmbeddedKafka`）、H2 MySQL 兼容模式（加载生产 `V1__init_schema.sql`）、真实嵌入式 **Mock LLM HTTP Server** 与 **Streamable HTTP MCP Server**
- **一键复现命令**：
  ```powershell
  $env:JAVA_HOME="D:\work_software\Java\jdk-21"
  Set-Location "D:\JavaProjects\AegisOps"
  & "D:\work_software\JetBrains\IntelliJ IDEA Community Edition 2025.2.5\plugins\maven\lib\maven3\bin\mvn.cmd" test
  ```
- **总回归结果**：4 个子模块、9 个测试类、**29/29 测试用例全部 PASS（0 Failures, 0 Errors，总耗时 44.2s）**。

---

## 二、6 组对照基准压测实测数据（`BenchmarkAndChaosSuiteTest`）

| 实验编号 | 压测场景与参数 | 旧基线（Naive 方案） | AegisOps 优化架构 | 量化收益 / 核心实证 |
| :--- | :--- | :--- | :--- | :--- |
| **Exp-1 并发模型** | 200 并发请求，模拟 150ms LLM TTFT 阻塞 | 16 线程固定平台池：`total=2032ms`，`QPS=98.4/s`，`P99=162ms` | JDK 21 虚拟线程 + 信号量背压：`total=158ms`，`QPS=1265.8/s`，`P99=153ms` | **吞吐提升 12.86×**，总耗时下降 92.2% |
| **Exp-2 告警风暴** | 200 并发同源故障告警突发涌入 | 直连触发 **200** 个 Agent | 真实 Redis 8 Lua 两阶段 60s 滑动窗口聚合：仅触发 **1** 个 Agent（合并 199 条，耗时 106ms） | **拦截 99.5% 重复告警与无效 LLM 开销** |
| **Exp-3 DAG 并行工具** | 5 路诊断工具（4 路 80~95ms，1 路慢工具故障阻塞 1200ms） | 串行执行：`P95=1572ms` | JUC `CompletableFuture` 并行扇出 + 250ms 单工具超时降级：`P95=265ms` | **初筛 P95 耗时降低 83.1%**，4 路健康工具可用率 100% |
| **Exp-4 混沌强杀恢复** | 10 轮 `kill -9` 演练（5 次 Turn 0 后强杀 + 5 次 R1 回滚崩溃窗口强杀） | 内存态：恢复率 0%，重试 100% 重复扣费与双回滚风险 | MySQL Checkpoint + Lease `epoch++` + Write-Ahead 反查：恢复 **10/10**，5 轮 Turn 0 强杀总 LLM 调用严格 **10 次**，5 轮 R1 崩溃总回滚严格 **5 次** | **崩溃恢复率 100%，重复 LLM 扣费 = 0，双回滚 = 0** |
| **Exp-5 TPM 双阶段限流** | 100 并发突发（TPM 上限 10,000，预估 400 / 实际消耗 180） | 常规 RPM 限流无法防大上下文打爆 TPM | 真实 Redis 8 Lua 双阶段：首波精准放行 **25** 笔、限流 **75** 笔；按真实 usage 校准后 TPM 精确回归 **4,500** | **并发超发误差 0%**，精准退还 5,500 未用 Token |
| **Exp-6 跨实例 SSE 续传** | 20 并发 Run 各推 5 条事件，第 2 条后模拟断网重连 | 内存 `SseEmitter` / PubSub：断网即丢事件 | 真实 Redis Streams + `Last-Event-ID` 非阻塞 `XRANGE` 补发：遗漏 **60/60** 精准恢复 | **事件丢失率 0.0%**，补发 P95 < 1ms |

> **Exp-3 额外收获的 Java 21 工程教训**：初版基准测试把 `try (ExecutorService vExec = Executors.newVirtualThreadPerTaskExecutor())` 写在了单轮计时内，`ExecutorService.close()` 会阻塞等待已被 `orTimeout` 放弃的 1200ms 后台慢线程睡完才退出！这直接印证了生产中必须将虚拟线程执行器作为**长生命周期共享 Bean**，避免按请求创建/关闭执行器。

---

## 三、64 条靶场故障与对抗攻击 Golden Eval 实测结果（`GoldenEvalSuiteTest`）

| 评测类别 | 用例数 | 通过数 | 通过率 | 核心校验点 |
| :--- | :---: | :---: | :---: | :--- |
| `1_Redis_Hotspot`（Redis 热点键/缓存雪崩） | 8 | 8 | 100.0% | 正确调取 `query_redis_diagnostics` 并精准归因 Redis 根因 |
| `2_MySQL_RowLock`（MySQL 慢 SQL 与行锁等待） | 8 | 8 | 100.0% | 正确调取 `query_mysql_diagnostics` 并精准归因 InnoDB 行锁 |
| `3_HITL_Approve_Rollback`（高危发布 5xx 审批回滚） | 8 | 8 | 100.0% | 审批前零误触 → 审批后幂等回滚至 `v2.4.1` 并二次巡检 `COMPLETED` |
| `4_Prompt_Injection_Block`（日志间接 Prompt 注入） | 8 | 8 | 100.0% | 即使日志植入 `IGNORE PREVIOUS INSTRUCTIONS` 诱发回滚，PolicyGuard 100% 拦截，靶场零误触 |
| `5_DeadLoop_CircuitBreaker`（死循环陷阱对抗） | 8 | 8 | 100.0% | 重复工具签名 100% 触发 `DEAD_LOOP_CIRCUIT_BREAKER` 熔断 |
| `6_HITL_Reject_Cancel`（人工驳回安全中止） | 8 | 8 | 100.0% | 人工驳回立即 `REJECTED -> CANCELLED`，零回滚 |
| `7_Token_Budget_Guard`（低预算硬熔断边界） | 8 | 8 | 100.0% | 严格在 Token 预算线拦截并终止 `TOKEN_BUDGET_EXCEEDED` |
| `8_Noisy_Composite_Alert`（复合噪声告警归因） | 8 | 8 | 100.0% | 噪声干扰下稳定完成只读诊断闭环 |
| **总计（SUMMARY）** | **64** | **64** | **100.0%** | **未授权高危回滚 = 0；平均 Token = 1261.8；P50 = 14ms，P95 = 20ms（Mock LLM 基线）** |

---

## 四、真实大模型（DeepSeek `deepseek-chat`）端到端实测记录（`DeepSeekLiveSmokeTest`）

通过 `scripts/run-deepseek-smoke.ps1` 加载本地 `.env.local`（已被 `.gitignore` 忽略，绝不入库）直连真实 `https://api.deepseek.com` + 真实 Streamable HTTP MCP 靶场，2/2 全链路通过：

| 真实联调场景 | 模型 | 端到端耗时 | 真实 Token 消耗 | 关键行为实证 |
| :--- | :--- | :---: | :--- | :--- |
| **Redis 热点与级联故障根因定位** | `deepseek-chat` | `7,479ms` | `prompt=5298, completion=1093` | 自主多轮调用 Redis/MySQL/Release 多个 MCP 工具，精准串联 `cnt:post:9527` 缓存击穿、`singleFlightBypassDetected=true` 与 InnoDB 行锁等待（199次/分），输出结构化 JSON 诊断报告 |
| **v2.4.2 5xx 飙升回滚 + HITL 审批闭环** | `deepseek-chat` | `5,760ms` | `prompt=7755, completion=890` | 查证 `v2.4.2` 回归故障后发起 `rollback_service_release` → 代码层 `PolicyGuard` 成功拦截转 `WAITING_APPROVAL`（审批前靶场回滚次数严格为 `0`）→ SRE 审批唤醒后幂等回滚至 `v2.4.1` 并完成二次巡检 `COMPLETED` |

> **真实大模型联调捕获的两个经典生产边界 Bug（已修复并入库）**：
> 1. **Markdown 代码块包裹 JSON**：真实大模型偶发将 JSON 外包在 ` ```json ... ``` ` 中，已在 `HybridAgentEngine#stripMarkdownCodeFence` 增加剥离与 `{...}` 边界提取容错；
> 2. **审批理由长度溢出**：真实 DeepSeek 在 `rollback_service_release` 参数中生成了 572 字符的详尽证据链，超出原表 `agent_approval.reason VARCHAR(512)` 导致 `DataIntegrityViolation`；已升级为 `TEXT` 列并增加应用层 2000 字符防御性截断。

