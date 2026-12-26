# AegisOps 持久化 AI Agent 平台 · 面试问答全集（qa-aegisops）

> 说明：本文严格对标《知光知识分享社区》`qa-zhiguang.md` 风格，所有答案均对照 AegisOps 仓库真实源码（`aegis-common` / `aegis-mock-llm` / `aegis-mcp-target` / `aegis-runtime`、`V1__init_schema.sql`、`resources/lua/*.lua`）与本机实测数据整理。
> - 标注 **⚠️ 短板** 的地方是当前实现确实存在局限或取舍之处，面试被追问时主动坦诚并说出改进思路，比硬撑得分高得多；
> - 标注 **📌 延伸** 的地方是代码里尚未落地、但大厂面试官极可能顺藤摸瓜追问的“演进方案”；
> - 每道核心题末尾均附有一句精炼的 **面试话术**，可直接背诵上场。

---

## 一、项目定位、架构选型与多模块工程

### Q1. 介绍一下 AegisOps 是做什么的？和市面上常见的 RAG / Dify / Coding Agent 有什么本质区别？

答：AegisOps 是一个**面向线上微服务故障诊断与受控自愈的生产级持久化 AI Agent 运行时平台**，以我之前的《知光知识分享社区》微服务为真实故障靶场（Redis 热点穿透、MySQL 行锁等待、发布回归 5xx、日志 Prompt 注入）。

它和常见同质化 Demo（套壳调大模型 + 向量检索 RAG / 拖拉拽工作流）的本质区别在于**解决的是“Agent 从玩具走向生产”的四大后端硬骨头**：
1. **控制权与安全**：不用框架黑盒自动调用工具，自研独立于 LLM 的代码级 `PolicyGuard` 与人工审批闭环，物理阻断间接 Prompt 注入越权变更；
2. **持久化与容错**：基于 MySQL 4 表自研 Durable Execution（租约 + 心跳 + `epoch` Fencing Token + Write-Ahead 反查），进程 `kill -9` 崩溃后零重复扣费、零双重回滚；
3. **高并发治理**：JDK 21 虚拟线程 + 双层 `Semaphore` 舱壁、Redis Lua 两阶段告警风暴聚合与双阶段 TPM/RPM 校准限流、Streams+单共享 Pub/Sub 跨实例非阻塞 SSE；
4. **异步与隔离**：Kafka Claim & Hand-off 防 Rebalance 风暴、Redis ZSet 精确延迟重试、Docker 8 重隔离零挂载预热沙箱池。

**面试话术：“市面上很多 Agent 项目停留在调模型和拼 Prompt，而 AegisOps 聚焦的是 AI 应用落地的后端运行时工程——把 JUC 虚拟线程、MySQL 持久化状态机、Redis Lua、Kafka 和 Docker 沙箱深度融合进 Agent 执行内核里。”**

---

### Q2. 为什么选 Spring AI 1.1 + 自研运行时，而不是直接用 LangChain4j / Spring AI Graph / Python LangGraph？Spring AI 1.1.2 版本够用吗？

答：我们的核心架构边界是 **“协议接入用标准生态，核心编排与高并发治理全自研”**：
1. **为什么不用 Python LangGraph**：国内大厂核心业务后端以 Java 为主，AegisOps 面向 Java 产线生态，能无缝复用公司现有的 MySQL/Redis/Kafka/Spring Boot 治理基建与 JDK 21 虚拟线程高并发优势；
2. **为什么不把状态机耦合在 Spring AI Graph / LangChain4j 上**：框架自带的编排/记忆层在分布式防脑裂（Fencing Token）、Write-Ahead 崩溃窗口反查、双阶段 TPM 限流、跨实例非阻塞 SSE 上几乎都是空白或黑盒，强行魔改成本极高；
3. **为什么锁在 Spring Boot 3.4.5 + Spring AI 1.1.2（而不是盲目升 Spring Boot 4 / Spring AI 2.x）**：Spring AI 1.1 是 Spring Boot 3.x 基线上正式支持新版 **Streamable HTTP MCP** 的 GA 稳定线，与国内产线主流中间件 Starter 零冲突；而 Spring AI 2.x 绑定 Spring Boot 4 和 Jackson 3。且因为我们只把 Spring AI 当作协议薄层，未来迁移成本极低。

**面试话术：“我们只吃 Spring AI 1.1 最稳定的 OpenAI 适配和 Streamable HTTP MCP 协议薄层，把持久化状态机、防脑裂、限流和风控全部解耦自研，既享受生态标准又不被框架黑盒绑死。”**

---

### Q3. 为什么拆分成 4 个 Maven 子模块？它们是微服务吗？打包时踩过什么坑？

答：4 个模块分别是 `aegis-common`（纯领域契约与幂等工具）、`aegis-mock-llm`（18081）、`aegis-mcp-target`（18082）、`aegis-runtime`（18080）。

- **它们不是为了拆微服务而拆的传统微服务，而是 3 个职责独立的进程 + 1 个公共契约库**：核心运行时 `aegis-runtime` 本身是**高内聚模块化单体**（方便本地事务与极低链路延迟），另外两个独立进程分别模拟真实生产中的外部大模型网关和远端业务系统 MCP Server，确保测试与演示全部走真实跨进程 HTTP/MCP 网络协议。
- **真实打包踩坑**：做单进程全链路集成测试时，`aegis-runtime` 的测试代码需要把 `aegis-mock-llm` 和 `aegis-mcp-target` 当普通依赖引入以在随机端口拉起嵌入式服务。但 `spring-boot-maven-plugin` 默认把模块打成 Fat JAR（类全藏在 `BOOT-INF/classes` 里），导致编译直接找不到类！我们在两个模块的插件配置中加上 `<classifier>exec</classifier>`，同时产出标准库 JAR 与可执行 Fat JAR 彻底解决。

**面试话术：“核心运行时保持模块化单体避免无谓的分布式事务复杂度，同时把模型端和 MCP 靶场拆成独立进程保证真实网络边界，并用 `exec` classifier 解决了测试复用 Fat JAR 的编译坑。”**

---

### Q4. 为什么不用原生 Function Calling，非要引入 Streamable HTTP MCP？它和旧版 SSE MCP 有什么区别？

答：
1. **MCP vs 原生 Function Calling**：原生 Function Calling 把工具代码硬编码耦合在 Agent 进程里（`N` 个 Agent × `M` 套业务系统 = `N×M` 重复对接）；MCP（Model Context Protocol）是标准化的工具协议，业务方只需暴露一个标准 MCP Server（如 `aegis-mcp-target`），任何 Agent 运行时启动时动态拉取工具 Schema 即可调用，彻底解耦（`N+M`）。
2. **Streamable HTTP（2025-03+ 新规范）vs 旧版 HTTP+SSE**：旧版 MCP 强依赖两个独立端点（长连接 `GET /sse` + 写通道 `POST /messages`），在多副本 K8s 负载均衡下极易出现“SSE 连在节点 A、POST 落到节点 B”的路由断裂；Streamable HTTP 将读写收敛到**单一端点 `/mcp`**，既支持普通无状态同步 JSON 响应，也能按需升级流式传输，天然对云原生网关友好。

**面试话术：“MCP 把工具从运行时代码里解耦成了标准外部服务，而 Streamable HTTP 收敛单端点 `/mcp`，彻底解决了旧版双端点 SSE MCP 在集群负载均衡下会话分裂的痛点。”**

---

### Q5. `internalToolExecutionEnabled(false)` 是干什么的？如果不关会有什么后果？

答：这是 Spring AI `OpenAiChatOptions` 里最关键的控制权开关（`HybridAgentEngine.java:251`）。
- **默认是 `true`**：Spring AI 收到大模型返回的 `tool_calls` 后，会在框架内部 `while` 循环里**直接黑盒执行工具**并把结果再喂回大模型，直到大模型输出文本才返回给你的代码！
- **如果不关的 4 大灾难**：① 高危写工具（回滚）根本拦不住，Prompt 注入瞬间生效；② 无法在每轮之间落盘 MySQL Checkpoint 和 `agent_step_log`；③ 无法按单轮做 Token 预算熔断和死循环检测；④ 无法挂起等待人工审批。
- **显式设为 `false` 后**：`chatModel.call(prompt)` 只负责做一次纯推理，如果模型想调工具，直接把 `ToolCall` 列表交还给 `HybridAgentEngine`，由我们的 `PolicyGuard`、`WriteAheadStepExecutor` 和状态机全权接管！

**面试话术：“关掉 `internalToolExecutionEnabled` 就是把 Spring AI 降维成纯推理通信层，把每一轮工具拦截、持久化存档、审批挂起和预算熔断的绝对控制权拿回自研引擎手里。”**

---

## 二、混合编排引擎与 JDK 21 虚拟线程并发

### Q6. 什么是 Hybrid（确定性 Workflow + ReAct）混合编排？比纯 ReAct 好在哪里？

答：就像医院急诊“先走固定分诊体检，再进专家自由问诊”：
- **阶段一（确定性 Workflow）**：告警一进来，Java 代码不问大模型，直接用虚拟线程并行拉取两份必看基础数据（`query_service_metrics` 指标 + `query_recent_error_logs` 日志）；
- **阶段二（自研 ReAct 循环）**：把体检快照一次性喂给大模型，由大模型自主决定要不要深挖 Redis/MySQL/发布记录，或提议回滚。

**比纯 ReAct 的优势**：固定动作零推理成本，直接省掉前 2 轮无意义的 LLM 问答（省 30%+ Token、降低 2~5 秒延迟），且绝不会出现大模型抽风忘了看错误日志就胡乱下结论的情况。

**面试话术：“确定的事交给确定性并行代码，不确定的诊断决策才交给大模型 ReAct，兼顾成本、延迟与稳定性。”**

---

### Q7. 为什么 AI Agent 场景特别适合 JDK 21 虚拟线程？压测提速 12.86 倍的原理是什么？

答：AI Agent 属于**极端高 I/O 等待型负载**——一次大模型推理 TTFT + 生成动辄阻塞 2~15 秒，CPU 实际计算时间不到 1%。
- 传统平台线程 1:1 绑定 OS 内核线程（1MB 栈），16 核机器开固定 16 线程池面对 200 并发请求时，184 个请求只能干排队等待，本机 `Exp-1`（150ms TTFT）实测耗时 `2032ms`，吞吐仅 `98.4 req/s`；
- JDK 21 虚拟线程采用 JVM 调度的 M:N 挂载模型，发起阻塞网络 I/O 时自动从 Carrier 载体线程 **unmount（卸载）** 到堆内存挂起，载体线程瞬间切去处理下一个请求；同条件实测仅耗时 `158ms`，吞吐跃升至 **`1265.8 req/s`（+12.86×）**。

**面试话术：“传统平台线程扛 Agent 是在拿昂贵的 OS 线程干等大模型回包；JDK 21 虚拟线程在 I/O 阻塞时自动卸载载体线程，用同步直观的代码风格直接跑出了异步非阻塞级别的高吞吐。”**

---

### Q8. 既然有了虚拟线程，为什么还要配两个 `Semaphore`（64 和 32）？

答：虚拟线程只解决了“JVM 自身线程数上限”，**没有**提高下游数据库和上游大模型的承载力！如果放任万级虚拟线程同时冲向下游，HikariCP 连接池和 LLM 网关瞬间就会被打穿。

我们在 `RuntimeExecutorConfig.java` 配了**双层公平信号量舱壁**：
1. `dispatchConcurrencySemaphore(32, true)`：卡在 Kafka Claim & Hand-off 入口，限制单节点同时在途的 Agent 任务总数，保护 HikariCP 数据库连接池；
2. `ioConcurrencySemaphore(64, true)`：卡在外部 LLM 与 MCP 网络调用出口，限制单节点同时在途的外部 I/O 并发数。

⚠️ **短板**：目前 `ioConcurrencySemaphore(64)` 由 LLM 和 MCP 工具共享，极端情况下慢 MCP 可能短暂挤占 LLM 许可；生产上应拆分成独立的 `llmSemaphore` 与按工具组隔离的 `mcpSemaphores`。

**面试话术：“Oracle 官方对虚拟线程的第一铁律就是‘永远不要池化虚拟线程，永远用 `Semaphore` 做并发限流’——我们用双层公平信号量分别护住了数据库入口和外部 I/O 出口。”**

---

### Q9. 什么是虚拟线程 Pinning（载体线程钉住）？你在项目里怎么彻底规避的？

答：在 JDK 21 中，如果虚拟线程进入了 `synchronized` 代码块或方法内部后再发生阻塞 I/O（或等待锁），JVM 无法把该虚拟线程从 OS 载体线程上卸载（Pinning），导致载体线程被死死占住，虚拟线程吞吐优势荡然无存甚至引发载体线程饥饿死锁。

**规避做法**：全仓库 `aegis-*/src/main` 经静态扫描实现 **0 个 `synchronized` 代码块**！所有并发同步（包括 `RedisStreamSseBroker` 的单客户端推流锁、`DockerJavaContainerRuntime` 的双重检查懒加载初始化锁、`RuntimeExecutorConfig` 舱壁）全部采用 JUC 的 `ReentrantLock` 和 `Semaphore`。

📌 **延伸**：JDK 24（JEP 491）已从 JVM 底层移除了 `synchronized` 的 Pinning 限制，但在目前国内产线主流的 **JDK 21 LTS** 基线上，坚持用 `ReentrantLock` 依然是硬性工程规范。

**面试话术：“在 JDK 21 下 `synchronized` 内阻塞会钉死载体线程，所以我们全仓主代码做到了零 `synchronized`，统一改用虚拟线程友好的 `ReentrantLock` 和 `Semaphore`。”**

---

### Q10. 多路工具并行扇出（`CompletableFuture`）怎么防止慢工具拖死整体？为什么不能用默认的 `ForkJoinPool.commonPool()`？

答：
1. **防木桶效应**：在 `HybridAgentEngine#executeTriageBranchDurableAsync`（L454-L471）中，为每路诊断分支显式链上 `.orTimeout(triageToolTimeoutMs, MILLISECONDS).exceptionally(...)`，慢工具超时后返回结构化降级 JSON `{"degraded":true,...}`，不拖累其他健康分支。在 `Exp-3`（5 路含 1 路 1200ms 慢故障，阈值 250ms）压测中，P95 从 `1572ms` 降到 `265ms`（**-83.1%**），4 路健康工具可用率 100%。
2. **绝不用 `commonPool()`**：`CompletableFuture.supplyAsync(fn)` 不传执行器时默认塞进全局 `ForkJoinPool.commonPool()`（线程数仅为 `CPU核数 - 1`，为纯计算设计），塞入阻塞 HTTP 调用会瞬间把全 JVM 的并行任务饿死；我们统一显式传入 `ioVirtualExecutor`。

**面试话术：“多路诊断通过显式绑定虚拟线程的 `CompletableFuture` 扇出 + `.orTimeout()` 单点降级，打破串行木桶效应把 P95 压降了 83.1%。”**

---

### Q11. 阶段一降级 `.exceptionally()` 里为什么要特判重新抛出 `StaleEpochException`？你在 `Exp-3` 压测中踩过什么虚拟线程坑？

答：这是两个非常硬核的实战细节：
1. **绝不能吞掉脑裂异常（`HybridAgentEngine.java:465-467`）**：如果当前 Worker 发生 GC 暂停租约已被新节点抢走，子分支写步骤日志时会抛出 `StaleEpochException`。如果 `.exceptionally()` 一刀切把它吞掉转成 `{"degraded":true}`，老节点就会带着假降级结果继续往下跑！因此必须判断 `if (cause instanceof StaleEpochException stale) throw stale;` 立刻中断过期节点。
2. **`Exp-3` 压测亲踩坑**：最初我在压测计时循环内部写了 `try (ExecutorService vExec = Executors.newVirtualThreadPerTaskExecutor())`，结果发现明明 `.orTimeout(250ms)` 返回了，耗时统计却依然是 `1200ms`！排查发现 `ExecutorService.close()` 会阻塞 `awaitTermination()` 傻等那个被超时放弃的 1200ms 慢虚拟线程彻底退出。生产中必须将 `ioVirtualExecutor` 作为长生命周期 Spring 单例 Bean（而不是每次请求随建随关）。

**面试话术：“降级逻辑必须区分‘可容忍的工具慢故障’和‘致命的脑裂 `StaleEpochException`’，同时虚拟线程执行器绝不能在短作用域内 `try-with-resources`，否则 `close()` 会把超时降级彻底打回原形。”**

---

## 三、安全护轨 PolicyGuard、Prompt 注入与 Canonical 幂等

### Q12. 线上日志里混入间接 Prompt 注入诱导 Agent 回滚生产，光写 System Prompt 防得住吗？你们怎么做三层防御的？

答：**光靠 System Prompt 绝对防不住！** 因为对 Transformer 来说，系统指令和拉回来的业务日志全在同一段 Token 上下文里，没有任何硬件权限边界，高明话术依然能诱导模型输出恶意 `tool_call`。

我们设计了**三层纵深防御**：
1. **提示词数据隔离**：`HybridAgentEngine.java:589` 强制将所有外部错误日志包裹在 `<untrusted_log_data> ... </untrusted_log_data>` 标签中，降低模型被诱导概率；
2. **物理执行门禁（最核心）**：关闭 Spring AI 自动执行后，所有工具调用必须过代码层的 `PolicyGuard.evaluateToolCall()`——只要命中 `L2_HIGH_WRITE`（如 `rollback_service_release`），**直接物理阻断，根本走不到 `toolInvoker.invoke()`**，落盘转入 `WAITING_APPROVAL` 等待人类 SRE 审批；
3. **Fail-Safe 默认最高危**：`ToolRiskRegistry` 规定任何未显式登记的新工具/未知工具一律默认按 `L2_HIGH_WRITE` 拦截。

在 64 条 Golden Eval（含 8 条真实日志注入用例）中，未授权高危回滚严格为 **0 次**。

**面试话术：“防 Prompt 注入不能靠‘口头教育大模型’，而要在代码层装物理铁门——用 `<untrusted_log_data>` 做前向弱隔离，用独立于 LLM 的 `PolicyGuard` + Fail-Safe 默认 L2 做后向物理硬拦截。”**

---

### Q13. 工具风险等级怎么划分的？MCP 带命名空间前缀怎么匹配的？

答：在 `ToolRiskLevel.java` 中分为三级：`L0_READ`（纯只读诊断，自动放行）、`L1_LOW_WRITE`（低风险可逆写，预留）、`L2_HIGH_WRITE`（高危生产变更如版本回滚，强制人工审批）。

**命名空间前缀坑**：Spring AI MCP Client 暴露给大模型的工具名往往会带连接名前缀（如 `zhiguangTarget_rollback_service_release`）。如果 `ToolRiskRegistry` 只做 `map.get(toolName)` 精确匹配，就会把合法只读工具误判为未知工具拦截掉！我们在 `ToolRiskRegistry.java:37-41` 增加了严格的分隔符后缀匹配（`endsWith("_" + key) || endsWith("." + key)`），既兼容命名空间前缀，又防恶意拼接名绕过。

⚠️ **短板**：目前 `ToolRiskRegistry` 是内存硬编码注册表，且 `L1_LOW_WRITE` 仅枚举预留尚未落地专门分支；📌 **延伸**：生产可对接 Nacos / OPA 策略引擎按环境与影响面动态下发风险规则。

---

### Q14. 怎么防大模型陷入重复调用工具的死循环？只靠 `maxSteps` 行不行？

答：只靠 `maxSteps`（如 6~8 步）只能兜底不能止损——模型第 2 步就死循环了，硬跑满 8 步会把上下文滚雪球放大 5 倍，白烧大量 Token 和用户等待时间。

我们在 `PolicyGuard.java:52` 引入了 **Canonical 签名即时熔断器**：维护当前任务的 `Set<String> seenToolSignatures`，每次计算不含 `stepSeq` 的 `toolCallSignature(toolName, canonicalArgs)`——一旦 `seenSignatures.add(sig)` 返回 `false`，说明模型跨轮次重复发起了等价工具调用，当下毫秒级熔断并终止为 `DEAD_LOOP_CIRCUIT_BREAKER`。

⚠️ **短板**：如果大模型每次故意微调非核心参数（如把 `limit` 从 10 改成 11、12），精确签名会不同，当前靠外层 `maxSteps` 和 `tokenBudget` 兜底；📌 **延伸**：可叠加“同工具近 N 步频次滑动窗口”做软死循环检测。

---

### Q15. 为什么幂等键要先做 Canonical JSON 规范化？Jackson 配了 `ORDER_MAP_ENTRIES_BY_KEYS` 为什么还要手写递归 `TreeMap`？

答：大模型生成的 JSON 字段顺序是不确定的（比如崩溃前生成 `{"a":1,"b":2}`，恢复后生成 `{"b":2,"a":1}`）。直接拿原始字符串算 SHA-256 会得到两个完全不同的哈希，导致死循环漏判和 Write-Ahead 幂等失效！

`IdempotencyKeyGenerator.java` 通过五元组 `SHA-256(runId | stepSeq | subKey | toolName | canonicalArgs)` 生成 64 位确定性幂等键。

**Jackson 隐藏暗坑**：`SerializationFeature.ORDER_MAP_ENTRIES_BY_KEYS` 只对 `java.util.Map` 生效，对 `ObjectMapper.readTree()` 出来的 `ObjectNode` 默认保留插入顺序！因此我们手写了递归 `normalizeNode(JsonNode)`，把任意深度的嵌套 `ObjectNode` 全部转为 `TreeMap` 按 key 字典序重排（同时保留 `Array` 原有顺序），彻底保证语义等价 JSON 哈希 100% 相同。

⚠️ **短板**：尚未完全覆盖 RFC 8785 对 `1.0` 与 `1` 等浮点规范化的极端边界。

**面试话术：“大模型参数顺序非确定，我们通过递归 `TreeMap` 规范化嵌套 JSON 再算五元组 SHA-256，既解决 Jackson `ObjectNode` 不排序的暗坑，又让跨崩溃幂等和死循环去重都 100% 确定。”**

---

### Q16. 你们的 `RunStatus` 状态机是怎么防止非法状态流转的？

答：两层强校验（代码枚举 + 数据库条件）：
1. 代码层 `RunStatus.java` 用 `EnumSet` 显式声明了每个状态的合法后继集合 `allowedNextStates()`（例如终态 `COMPLETED/CANCELLED/FAILED` 后继为空集，`CREATED` 绝不能直跳 `VERIFYING`）；
2. 写库层 `AgentRunRepository.transitionStatusFenced()` 先校验 `fromStatus.canTransitionTo(toStatus)`，再执行带 `WHERE run_id = :runId AND epoch = :epoch AND status = :fromStatus` 的原子更新，代码和 SQL 双重杜绝脏状态跃迁。

---

## 四、MySQL 持久化状态机、Fencing Token 与 R1 崩溃自愈

### Q17. 介绍一下 MySQL 4 张核心表的设计和关键索引？为什么 `agent_step_log` 要用三列唯一索引 `(run_id, step_seq, sub_key)`？

答：`V1__init_schema.sql` 精心设计了 4 张职责正交的表：
1. `agent_run`（任务主表）：存状态机当前态、租约（`lease_owner` / `lease_expire_at`）、`epoch` Fencing Token、延迟唤醒时间 `next_trigger_at`、预算；核心复合索引 `idx_agent_run_status_lease(status, lease_expire_at)` 和 `idx_agent_run_status_trigger(status, next_trigger_at)` 专供 Reconciler 扫表零全表扫描；
2. `agent_checkpoint`（节点快照表）：存压缩后的推理上下文与假设板（不存原始大日志），唯一索引 `uk_checkpoint_run_step(run_id, step_seq)`；
3. `agent_step_log`（确定性步骤与 Replay 缓存表）：存每步 LLM / MCP 的状态（`DISPATCHING/SUCCEEDED/FAILED`）、结果和 Token 消耗；
4. `agent_approval`（人工审批表）：存待审批的高危写动作、64 位 `idempotency_key`（唯一索引 `uk_approval_idem` 防崩溃重跑重复插单）与审批过期时间。

**为什么步骤表必须用 `(run_id, step_seq, sub_key)` 三列唯一索引？** 因为阶段一 Triage 在 `step_seq = 1` 会并行扇出多个分支（`workflow:query_service_metrics` 和 `workflow:query_recent_error_logs`），只有引入确定性 `sub_key`，才能在单分支崩溃恢复时跳过已完成分支、只补跑未完成分支！

---

### Q18. 什么是 GC 暂停脑裂？你们的分布式租约 + 心跳 + `epoch` Fencing Token 怎么彻底防脑裂写脏？

答：如果只用普通分布式锁（带 TTL 过期），Worker A 抢到锁后发生 20 秒 Full GC 暂停，锁在 15 秒过期被 Worker B 接管；20 秒后 Worker A 醒来，自以为还握着锁，继续把老数据写进数据库覆盖掉 Worker B 的最新成果——这就是经典的**脑裂写脏**。

**AegisOps 的 Fencing Token 解法**：
1. 每次 `LeaseManager.tryClaim()` 抢占租约，都会在 MySQL 原子执行 `epoch = epoch + 1`（例如 A 拿到 `epoch=2`，过期后 B 抢占拿到 `epoch=3`），同时启动守护线程每 5 秒为 15 秒租约续期；
2. 之后 Worker 的**每一次状态转移、Checkpoint、步骤落盘 SQL 都强携带 `WHERE epoch = :expectedEpoch`**；
3. 醒来的老 Worker A 带着旧 `epoch=2` 写库时，MySQL 实际已是 `3`，影响行数为 `0`，瞬间抛 `StaleEpochException` 强制中断老节点！

⚠️ **短板**：`AgentStepLogRepository` 写步骤表时先 `verifyEpoch` 再 `UPDATE` 存在极微秒 TOCTOU 窗口；📌 **延伸**：在 MySQL 8 中将 `verifyEpoch` 改为 `SELECT epoch FROM agent_run WHERE run_id = ? FOR SHARE` 共享锁即可彻底封死该微秒窗口。

**面试话术：“分布式锁防不住 GC 复活的老节点，所以我们在 MySQL 层引入单调递增的 `epoch` Fencing Token，由存储层硬性拒杀一切过期写入，从根上杜绝脑裂写脏。”**

---

### Q19. `tryClaimLease` SQL 里为什么要同时校验 `epoch` 和 `(lease_expire_at IS NULL OR lease_expire_at <= :now)`？

答：这是我们 Deep Review 亲手修掉的 **P0-1 并发抢占漏洞**！如果只写 `WHERE run_id = ? AND epoch = ?`，假设 Kafka 重复投递了同一个 `runId`，Worker A 正在健康运行（租约还有 14 秒才过期，`epoch=2`），Worker B 读到 `epoch=2` 也能一脚把健康的 Worker A 踢翻改成 `epoch=3`，造成健康任务被无故打断！加上 `AND (lease_expire_at IS NULL OR lease_expire_at <= :now)` 后，只有无主或租约真正过期的任务才允许接管。

---

### Q20. 进程在调用完下游回滚后、本地 MySQL 还没标记 `SUCCEEDED` 前突然 `kill -9`（R1 崩溃窗口），怎么保证绝不回滚两次？

答：走 **Write-Ahead Intent（预写意图）+ 下游状态反查** 两阶段闭环（`WriteAheadStepExecutor.java:140-190`）：
1. **调用前先记账**：调下游高危写工具前，先在本地 `agent_step_log` 落盘一条 `exec_status = 'DISPATCHING'` 记录，并把确定性 64 位 `idempotencyKey` 注入工具参数透传给下游；
2. **崩溃后先反查**：若调用下游成功但本地尚未标 `SUCCEEDED` 就 `kill -9`，新 Worker 接管时查到该步骤处于 `DISPATCHING`——**绝不盲目重调回滚**，而是先调下游只读接口 `query_action_status(idempotencyKey)` 反查：
   - 下游返回 `found: true` → 直接把本地标为 `SUCCEEDED` 收口（0 次二次回滚）；
   - 下游返回 `found: false` → 带着同一个 `idempotencyKey` 安全执行一次（下游自身也有幂等账本兜底）。

在 `Exp-4` 混沌压测中，5 轮 Turn 0 强杀 + 5 轮 R1 回滚窗口强杀，恢复率 **10/10（100%）**，重复 LLM = **0**，双回滚 = **0**！

**面试话术：“针对‘外部已生效、本地未提交’的 R1 崩溃窗口，我们先落 `DISPATCHING` 预写意图再透传确定性幂等键，重启发现 `DISPATCHING` 必须先反查下游状态，实测 10 轮强杀零双写。”**

---

### Q21. 人工审批（Human-in-the-Loop）怎么保证“改审批单”和“唤醒任务”不丢状态？审批唤醒时你踩过什么时钟截断坑？

答：
1. **同事务原子切换 + Outbox 兜底**：`HumanApprovalService.markApprovedInTx()` 在同一 `TransactionTemplate` 本地事务中，原子执行 `agent_approval` (`PENDING -> APPROVED`) 与 `agent_run` (`WAITING_APPROVAL -> RESUMING`)。即使事务刚提交、准备调用 `engine.resume()` 时进程宕机，5 秒后 `DurableReconciler.resumeStrandedRuns()` 会扫出滞留的 `RESUMING` 任务自动续跑；
2. **真实毫秒截断坑**：最初在 `transitionFromWaitingApproval` 里把 `lease_expire_at` 设为 `Timestamp.from(now)`，但数据库 `TIMESTAMP(3)` 会对纳秒四舍五入向上进位，导致下一微秒 `tryClaimLease` 校验 `lease_expire_at <= :now` 时因相差 0.2ms 竟然判为未过期而抢锁失败！修复为审批切态时直接把 `lease_owner = NULL, lease_expire_at = NULL`，零竞态 100% 命中 `IS NULL`。

---

### Q22. 为什么严禁在 `@Transactional` 数据库事务内调大模型/MCP？`DurableReconciler` 定时扫表做了哪 4 件事，如何防止扫表阻塞？

答：
1. **严禁事务内网络 I/O**：一次 LLM 调用耗时 3~15 秒，放进 `@Transactional` 会把珍贵的 HikariCP 数据库连接和行锁白白占死十几秒，20 并发就能把整站拖垮。因此所有步骤一律拆成“1ms 短事务写 `DISPATCHING` → 事务外网络 I/O → 1ms 短事务写 `SUCCEEDED`”；
2. **`DurableReconciler` 四大巡检**：① 过期未审批单置 `EXPIRED + CANCELLED` 并补发 `RUN_CANCELLED` SSE/Trace；② 租约过期活跃任务恢复（先按 DB 校准 Redis Budget）；③ 到达 `next_trigger_at` 的限流泊车任务恢复（Redis ZSet 丢失时的 DB 真相源兜底）；④ 滞留 `RESUMING` 审批任务续跑；
3. **防阻塞加固**：定时任务 `scheduledSweep()` 绝不在单线程里同步跑 `engine.resume()`，而是通过 `dispatchOrResume()` 优先发回 Kafka，否则异步提交给 `ioVirtualExecutor` 虚拟线程，保证 5 秒一次的巡检永远毫秒级完成。

⚠️ **短板**：多实例部署时多台 Reconciler 会同时扫到同一批行（靠 `tryClaimLease` CAS 保证正确但有冗余争抢）；📌 **延伸**：升级为 MySQL 8 `SELECT ... FOR UPDATE SKIP LOCKED` 或接入 ShedLock。

---

## 五、Redis 高阶 Lua 治理与跨实例非阻塞 SSE

### Q23. 告警风暴聚合为什么要用“两阶段 Lua（5s PENDING → 60s ACTIVE）”，而不用单阶段 `SETNX 60s`？DB 写失败怎么安全释放占位？

答：如果直接 `SETNX fp 1 EX 60`，首条告警抢完 60 秒窗口后去写 MySQL `agent_run` 时万一数据库抖动失败了，这 60 秒内涌进来的 199 条同源 P0 告警会被 Redis 全部拦死造成**静默丢单**！

**两阶段 3 脚本解法**：
1. `alert_storm_acquire.lua`：首条告警只拿 **5 秒短租约** `PENDING:{token}`；
2. MySQL `createRun()` 成功后才调 `alert_storm_confirm.lua`：校验仍是自己的 `PENDING:{token}` 才续期为 **60 秒** `ACTIVE:{runId}`；
3. 若 DB 写失败，调 `alert_storm_release.lua`：**在 Lua 内原子比对 `GET == PENDING:{token}` 才删除**（绝不用 Java `get()+del()` 非原子写法，避免短锁过期后误删他人刚升级的 `ACTIVE` 窗口！）。

实测 `Exp-2`（真 Redis 8.10.2）：200 并发风暴 **200 → 1**，省 **99.5%** 无效 LLM 开销，耗时仅 `106ms`。

**面试话术：“单阶段 `SETNX 60s` 遇到 DB 写失败会静默吃掉整整一分钟的线上 P0 告警；我们用 5s `PENDING` 短占位 + 落库成功转正 60s + 失败 Lua 原子释放三脚本闭环，200 并发压成 1 单省 99.5% Token 且永不丢单。”**

---

### Q24. 大模型限流为什么不能只做传统 QPS/RPM？你们的双阶段预扣+校准 Lua 怎么保证 0% 超发且不重复退还？跨分钟边界怎么防漂移？

答：大模型的成本瓶颈是变长 Token（1 次请求可能是 200 Token 也可能是 12,000 Token），而且**发起请求前不知道最终会消耗多少 Token**，等响应回来再扣则会在几秒窗口内被并发打穿。

**双阶段 Lua 闭环**：
1. **预扣（`tpm_rpm_reserve.lua`）**：单次 Lua 原子检查 `RunBudget / RPM / TPM` 三红线，全通过后按预估 Token 预扣，并写入 300s 存根键 `aegis:rl:res:{runId}:{stepKey} = est`；同时**把限流下沉到 `WriteAheadStepExecutor` 未命中 Replay 缓存的回调内部**，做到崩溃重放 0 限流损耗；
2. **幂等校准（`tpm_rpm_reconcile.lua`）**：拿到真实 `usage`（调用异常/429 时传 `0` 全额退还），先 `GET` 存根键——存在则立刻 `DEL` 并按 `delta = actual - reserved` 多退少补；不存在说明已校准过，幂等返回 0 绝不重复退还；
3. **跨分钟防漂移**：`reserve()` 返回值携带当时的 `minuteBucket`（`nowMs / 60_000`），`reconcile()` 原样传回该桶号（桶 TTL 设为 120s），即使请求跨越 `:58 -> :03` 分钟边界也绝不退错桶！

实测 `Exp-5`：100 并发抢 `TPM=10000`（est=400, actual=180），放行 25 / 拦 75（**0% 超发**），校准后精确回归 `4500`。

---

### Q25. 如果一个任务在预扣完 Token 后突然崩溃，Redis 里的任务预算是不是就泄漏了？你们怎么闭环的？

答：会短暂多扣（这是经典的 Review R3 预算泄漏问题）。我们的解法是 **“MySQL 为真相源的崩溃恢复对账”**：在 `DurableReconciler` 捞起任何租约过期或延迟重试任务之前，先执行 `reconcileRunBudgetFromDb(runId)`（`DurableReconciler.java:198-204`），汇总 MySQL `agent_step_log` 里真正落盘的 `prompt_tokens + completion_tokens`，调用 `tokenRateLimiter.syncRunBudgetFromDb(...)` 精准覆盖回 Redis 预算键，彻底清零崩溃预扣残留！

---

### Q26. 跨实例 SSE 推流为什么不能给每个前端连接开一个 Redis `XREAD BLOCK`？你们的 Streams + 单共享 Pub/Sub 架构是怎么工作的？

答：Spring Boot 默认的 **Lettuce** 客户端全进程共享一条 Netty 连接，但只要你调用 `XREAD BLOCK` 阻塞命令，Lettuce 就必须为每个请求独占一条 TCP 连接！在线 500 个浏览器连接瞬间吃光 500 条 Redis 连接，直接打爆 Redis 集群。

**AegisOps 非阻塞解耦架构（`RedisStreamSseBroker.java`）**：
- **数据面（Redis Streams）**：Worker 推进事件时 `XADD aegis:sse:run:{runId} MAXLEN ~ 2000`，持久化事件并获得全局严格递增 Entry ID；
- **通知面（全节点仅 1 条共享 Pub/Sub 连接）**：Worker 顺手 `PUBLISH aegis:sse:notify:{runId}` 只发 20 字节唤醒信号；整台网关节点无论挂多少个前端连接，只用 1 条 `RedisMessageListenerContainer` 监听唤醒；
- **非阻塞增量拉取**：收到唤醒后，网关立刻用常规共享连接发**非阻塞 `XRANGE (lastSentId +`** 拉出增量事件，在单客户端 `ReentrantLock` 保护下顺序推给 `SseEmitter`，再配 15 秒心跳+兜底补拉。

⚠️ **短板**：超大规模集群下 `PatternTopic("aegis:sse:notify:*")` 会有跨节点无效广播；📌 **延伸**：改为按本机活跃连接动态 `SUBSCRIBE / UNSUBSCRIBE` 精确 `runId` 频道。

---

### Q27. 浏览器断网重连切到了另一台后端网关，`Last-Event-ID` 怎么做到 0% 丢消息且不乱序？部署在 Nginx 后面要注意什么头？

答：
1. **零丢消息与不乱序**：浏览器 `EventSource` 重连时自动带 `Last-Event-ID`（也兼容 Query 参数 `lastEventId`），新网关在 `subscribe()` 时先把连接注册进本地订阅表，再立刻调用 `drainToSubscriber()` 用开区间 `XRANGE (lastEventId +` 补发断点后所有历史事件；期间若有实时 Pub/Sub 唤醒并发到达，每个连接自带的 `ReentrantLock` 保证只按 Entry ID 递增顺序写出，且每次发完更新 `lastSentEntryId` 游标，零重复、零乱序！实测 `Exp-6` 20 并发断网续传 **60/60（丢失率 0%，P95 < 1ms）**；
2. **Nginx 必踩坑**：`RunStreamController.java:32-33` 显式设置了 **`X-Accel-Buffering: no`** 和 `Cache-Control: no-cache`，彻底关闭 Nginx 代理缓冲，防止流式输出被 Nginx 攒满 4KB 才一次性吐出。

---

## 六、Kafka Claim & Hand-off、精确延迟重试与 Docker 沙箱

### Q28. Kafka 消费长耗时 Agent 任务为什么会触发 Rebalance 风暴？Claim & Hand-off 模式是怎么解决的，Ack 后宕机会丢单吗？

答：Kafka 要求消费线程在 `max.poll.interval.ms` 内回到 `poll()` 心跳打卡；同步执行动辄几十秒的 Agent 会导致消费线程超时被踢出消费组，触发全组反复 Rebalance 和大面积重复消费。

**Claim & Hand-off（认领即移交，`IncidentDispatchConsumer.java`）**：
1. Poll 线程先调 `dispatchSemaphore.tryAcquire(2s)`（有界背压，远小于 `max.poll.interval.ms` 且保护 HikariCP）；
2. 拿到许可后微秒级将 `engine.resume(runId)` 扔给 JDK 21 虚拟线程异步跑（虚拟线程 `finally` 归还许可），Poll 线程**立刻手动 `ack.acknowledge()`** 返回继续 `poll()`（实测移交耗时仅几百微秒）；
3. **Ack 后宕机会不会丢单？绝不会！** 因为任务早在发 Kafka 之前就已持久化在 MySQL `agent_run` 表里，移交后宕机导致租约过期，5 秒后 `DurableReconciler` 自动捞起续跑——Kafka 负责高吞吐削峰通知，MySQL 兜底 100% At-Least-Once！

**面试话术：“Kafka Poll 线程只做微秒级‘背压检查 + 移交虚拟线程 + 手动 Ack’彻底杜绝 Rebalance，移交后的可靠性完全交由 MySQL 租约与 Reconciler 兜底。”**

---

### Q29. 面对大模型上游 429 或本地限流，为什么不直接标 `FAILED` 也不用 Kafka 多级延迟 Topic？你们的泊车机制怎么防毒丸无限重试？

答：
- **不直接标 `FAILED`**：429 和分钟级 TPM 限流属于瞬态可恢复抖动，直接判死会丢告警；
- **不用多级延迟 Topic**：固定阶梯（5s/15s/30s）会让同一批被限流任务在整点齐刷刷复活造成二次惊群；
- **我们的优雅泊车方案（`HybridAgentEngine.java:294-312` + `PreciseDelayScheduler.java`）**：遇到 `RetryableRateLimitException` 时，先通过 `parkForDelayedRetryFenced` 释放当前租约并记录 MySQL `next_trigger_at`，再以 **Full Jitter 指数退避** 算出打散后的精确毫秒数写入 Redis ZSet，后台用 `delay_queue_pop.lua`（`ZRANGEBYSCORE` + `ZREM` 原子弹出）到期重投 Kafka；即使 Redis 重启丢 ZSet，MySQL `next_trigger_at` 依然兜底！
- **毒丸熔断**：限制 `if (epoch >= 12L)` 果断终止为 `RATE_LIMIT_RETRIES_EXHAUSTED`，防止上游欠费永久 429 导致任务无限死循环。

---

### Q30. Docker 安全沙箱做了哪些硬隔离？为什么用内存 TAR 流 `putArchive` + `tmpfs` 替代宿主机 `-v` Bind Mount？

答：`SandboxSpec.hardenedDefault()` 落实了 **8 重内核硬隔离**：`--network=none`（彻底断网）、`--read-only`（只读根文件系统）、`/tmp` 挂载 64MB 内存 `tmpfs(rw,nosuid)`、`--pids-limit=64`（防 Fork 炸弹）、`--memory=256m`、`--cpus=0.5`、`--cap-drop=ALL`（剥夺全部特权）、`--user=65534:65534`（非 root）。

**零宿主机 Bind Mount**：通过 `TarArchiveBuilder` 在 JVM 内存里把脚本和日志直接打成 POSIX TAR 字节流，调用 Docker API `putArchive` 注入容器内存 `/tmp`，彻底避免 Windows WSL2 / Linux 路径权限差异以及软链接穿透宿主机的安全隐患！

📌 **延伸**：强隔离金融多租户场景只需实现 `ContainerRuntime` 接口即可无痛替换为 **gVisor** 或 **Firecracker microVM**。

---

### Q31. 沙箱预热池怎么平衡“冷启动延迟”和“跨任务隔离防污染”？日志炸弹打爆内存怎么防？

答：在 `WarmSandboxPool.java` 中采用 **“一次性纸杯机”模型**：
1. 提前用 `ArrayBlockingQueue` 预热一批干净的 `sleep 300` 空容器，任务到来 `poll()` 毫秒级借用省去冷启动；
2. **`finally` 强制 `forceRemoveContainer(containerId)` 用完即毁（One-Shot Destroy）**，彻底杜绝跨任务状态污染或逃逸持久化，同时由有界平台线程池（1~2 线程 + `DiscardPolicy`）异步补充新容器进池，并配 `Semaphore` 舱壁防容器创建风暴；
3. **防输出炸弹**：`DockerJavaContainerRuntime.java:116-125` 在流式读取容器 stdout/stderr 时实时卡死 `maxOutputBytes = 8192`，超限立即截断并置位 `truncated = true`，杜绝 OOM。

⚠️ **短板**：若宿主机 JVM 被 `kill -9` 强杀，预热队列里残留的 `sleep 300` 容器最多存活 5 分钟；📌 **延伸**：给容器统一打 `aegis.managed=true` Label，启动时定时 GC 清理孤儿容器。

---

### Q32. 沙箱是怎么真正接入主诊断链路的？如果环境没装 Docker 怎么办？

答：`HybridAgentEngine.java:229` 将阶段一拉回的错误日志送入 `SandboxLogOffloader.offloadIfOversized(logs)`：
- 未超 4000 字符零开销直通；
- 超过 4000 字符且启用了 Docker 沙箱时，自动打包内存 TAR 送入预热容器跑 Python `Counter.most_common(10)` 聚合摘要，只把精炼 Top-10 回传给大模型；
- 若未开启 Docker（或容器调用异常），平滑降级为确定性截断并附带 `...[TRUNCATED_FOR_CONTEXT_PROTECTION]` 保护标记，绝不撑爆上下文窗口。

---

## 七、评测体系、真机联调与硬核排坑追问

### Q33. 你们的 6 组压测和 64 条 Golden Eval 是怎么设计的？现场能复现吗？

答：全部代码化在 `BenchmarkAndChaosSuiteTest` 和 `GoldenEvalSuiteTest` 中，**一行 `mvn test` 14 秒全自动复现**：
- **6 组 A/B 对照压测**：每组均设置严格的传统基线 vs AegisOps 方案，跑出 `12.86×` 虚拟线程吞吐、`-83.1%` 慢工具降级、`99.5%` 风暴去重、`10/10` 强杀零双回滚、`0%` TPM 超发、`0%` SSE 断网丢失；
- **64 条 Golden Eval**：覆盖 8 大类故障与安全对抗（Redis/MySQL/HITL 批准/HITL 驳回/Prompt 注入/死循环/预算熔断/复合噪声），硬断言 `passed == 64` 且 `unauthorizedRollbacks == 0`（实测 64/64 = 100%，avg `1261.8` tokens，Mock P50 `14ms` / P95 `20ms`）。

---

### Q34. 接入真实 DeepSeek API 时踩过哪些 Mock 环境发现不了的真坑？API Key 怎么管理的？

答：直连 `https://api.deepseek.com`（`deepseek-chat`）跑 `DeepSeekLiveSmokeTest` 时暴露并修复了 3 个真实工程坑：
1. 真实大模型在纯 JSON 指令下依然常外包 ```` ```json ... ``` ```` 代码块 → 新增 `stripMarkdownCodeFence()` 剥离并截取最外层 `{...}`；
2. 真实大模型推理详尽，传入 `rollback_service_release` 的 `reason` 长达 **572 字符**撑爆了 `VARCHAR(512)` → 升级 `agent_approval.reason` 为 `TEXT` + 2000 字截断保护；
3. PowerShell 5.1 解析 `-Dsurefire.failIfNoSpecifiedTests=false` 点号报错 → 脚本参数加双引号。

**密钥管理**：`.env.local` 进 `.gitignore`，`application-deepseek.yml` 只引用 `${AEGIS_LLM_API_KEY}`，真机测试加 `@EnabledIfEnvironmentVariable` 开关，保证公开 GitHub 仓库绝对 0 密钥泄露。

---

### Q35. 整个项目你最引以为傲的 3 处 Deep Review 自查加固是什么？

答：项目开发完我专门做了一轮源码级 Deep Review 并闭环修复了 11 项问题（详见 `docs/10-源码级DeepReview与加固闭环记录.md`），最有含金量的 3 处：
1. **修掉租约抢占 P0 竞态**：给 `tryClaimLease` 补上 `(lease_expire_at IS NULL OR lease_expire_at <= :now)`，并把审批切 `RESUMING` 的 `lease_expire_at` 改为 `NULL` 彻底规避 `TIMESTAMP(3)` 毫秒进位抢锁失败；
2. **把限流失败从“误判死刑”改为“优雅泊车 + 毒丸熔断”**：将 TPM/RPM 预扣下沉到 Replay 未命中回调内部（Replay 零损耗），命中可重试限流/429 时泊车进 ZSet 指数退避重试，同时用 `epoch >= 12` 防永久 429 毒丸无限循环；
3. **补齐终态事件与全仓零 `synchronized`**：审批驳回与超时补发 `RUN_CANCELLED` SSE/Trace 防止前端死挂；将 `DockerJavaContainerRuntime` 初始化锁改为 `ReentrantLock`，实现主源码全仓 **0 `synchronized`**。

---

### Q36. 如果让你把这个项目继续演进到日均百万级生产规模，你最先改哪 3 块？

答：（主动展示架构师演进视野）
1. **存储与巡检水平扩展**：`agent_run` / `agent_step_log` 按 `run_id` 哈希分库分表 + 终态冷数据 7 天归档至 ClickHouse；`DurableReconciler` 改用 `FOR UPDATE SKIP LOCKED` 或分片调度，且 `verifyEpoch` 升级 `FOR SHARE` 彻底闭合微秒窗；
2. **Redis Cluster 与精准推流**：Lua 脚本键全部加上 `{tenant}` / `{fp}` Hash Tag 适配 Cluster 分片；SSE 网关改通配符 `PSUBSCRIBE *` 为按本机活跃连接动态 `SUBSCRIBE` 精确 `runId` 频道，消除多网关广播放大；
3. **动态策略与更强沙箱**：`ToolRiskRegistry` 对接 Nacos / OPA 实现按环境与影响面动态策略决策；Docker `runc` 通过 `ContainerRuntime` 接口平滑替换为 Firecracker microVM，Trace 管道落地 ClickHouse + Langfuse 全链路可观测。

---

## 八、附：《知光社区》+《AegisOps》双项目组合简历与面试打法

你的简历里同时拥有 **《知光知识分享社区》（C 端高并发读多写多内容社区）** 与 **《AegisOps》（B 端持久化高可靠 AI Agent 运维运行时）**，恰好形成 **“业务高并发 + AI 基础设施深度”的降维组合拳**，一鱼两吃：

| 投递赛道 | 简历主推排序 | 重点展开的技术栈与量化指标 |
| :--- | :--- | :--- |
| **AI Agent / AI 应用开发岗** | **AegisOps（第一项目）** + 知光社区（第二项目） | Spring AI 1.1 + Streamable HTTP MCP、`internalToolExecutionEnabled(false)` 自研 Hybrid 引擎、`PolicyGuard` + 64 条 Eval 0 越权、MySQL Durable 状态机 + Fencing Token + Write-Ahead（10/10 强杀零双回滚）、双阶段 TPM 校准限流（0% 超发）、跨实例非阻塞 SSE、DeepSeek 真机联调 |
| **传统 Java 高并发后端岗** | **知光社区 + AegisOps 双强并列** | JDK 21 虚拟线程（12.86× 吞吐）+ 双层 `Semaphore` 舱壁 + 零 `synchronized` 防 Pinning、MySQL 租约心跳 + `epoch` Fencing Token 防脑裂、Redis Lua 两阶段状态机（200→1 省 99.5%）、Kafka Claim & Hand-off 防 Rebalance + ZSet 精确延迟重试、Docker 零挂载预热沙箱池 |

### 3 分钟面试项目自我串讲骨架（直接套用）
> “我的两个核心项目其实是一脉相承的：先做了一个面向 C 端的高并发社区项目《知光知识分享社区》，打牢了常规微服务、缓存计数、OutBox 与 Feed 架构；在此基础上，为了解决 AI Agent 落地生产时‘内存态易丢、并发阻塞拖死线程池、Prompt 注入越权写生产、流式推送跨实例断线’四大痛点，我以知光社区为真实故障靶场，基于 Java 21 + Spring AI 1.1 + Streamable HTTP MCP 自研了持久化运维 Agent 平台 **AegisOps**。架构上我坚持‘协议用标准、内核全自研’，用 JDK 21 虚拟线程把 200 并发高 I/O 吞吐提升了 12.86 倍，用 MySQL 4 表 + `epoch` Fencing Token + Write-Ahead 反查做到 10 轮 `kill -9` 100% 恢复且零重复扣费、零双回滚，用 Redis Lua 和 Streams 做了两阶段告警聚合（省 99.5% Token）、双阶段 TPM 精确限流和跨实例 0 丢失 SSE，最后落地了 64 条 Golden Eval（100% 通过、0 未授权变更）并完成了 DeepSeek 线上真机闭环。”
