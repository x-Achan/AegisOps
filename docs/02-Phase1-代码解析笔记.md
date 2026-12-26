# 02 - Phase 1 代码解析笔记（面向学习与面试复盘）

> **阅读建议**：按“契约层 → 靶场 MCP 层 → Mock LLM 层 → 自研 Runtime 内核”的顺序读源码，每一节都对应面试官最容易深挖的工程问题。

---

## 一、`aegis-common`：领域契约与确定性幂等基石

### 1. 显式状态机：`RunStatus.java`
- **源码位置**：`aegis-common/src/main/java/com/aegisops/common/enums/RunStatus.java`
- **为什么这样写**：
  - 很多初级项目直接用 `run.setStatus("COMPLETED")`，一旦并发或异常处理写乱，可能出现 `COMPLETED -> INVESTIGATING` 或跳过审批直接 `CREATED -> VERIFYING` 的非法脏状态。
  - 我们在枚举里用 `allowedNextStates()` 硬编码合法转移矩阵，并在 `HybridAgentEngine#transition()` 强制校验——这是最轻量但极有效的**状态机防御性编程**。

### 2. 规范化 JSON 与确定性幂等键：`IdempotencyKeyGenerator.java`
- **源码位置**：`aegis-common/src/main/java/com/aegisops/common/util/IdempotencyKeyGenerator.java`
- **核心学习点（面试高频加分点）**：
  - 大模型每次输出 JSON 参数的字段顺序是**非确定性的**：第 1 次可能输出 `{"service":"zg","version":"v1"}`，重试或第 2 次可能输出 `{"version":"v1","service":"zg"}`。
  - 如果直接对原始 JSON 字符串做 SHA-256，两次等价调用会算出**完全不同的幂等键**，导致幂等失效或死循环漏判！
  - 因此 `canonicalizeJson()` 会把 JSON 递归展开成 `TreeMap` 按键字典序重排后再序列化求 SHA-256。
  - **两处复用**：
    1. `generate(runId, stepSeq, subKey, toolName, rawArgsJson)`：用于 Write-Ahead 写幂等键（含 `subKey` 支持并行子分支）；
    2. `toolCallSignature(toolName, rawArgsJson)`：去掉 `stepSeq` 只比较工具名与规范化参数，用于**死循环检测**。

---

## 二、`aegis-mcp-target`：Streamable HTTP MCP 靶场服务

### 1. 为什么用 MCP 协议而不是直接写 HTTP Controller？
- **源码位置**：
  - `aegis-mcp-target/src/main/resources/application.yml`
  - `aegis-mcp-target/src/main/java/com/aegisops/mcptarget/tools/ZhiguangDiagnosticsTools.java`
  - `aegis-mcp-target/src/main/java/com/aegisops/mcptarget/config/McpServerConfig.java`
- **核心机制解析**：
  1. 在 `application.yml` 中配置 `spring.ai.mcp.server.protocol: STREAMABLE` 与 `mcp-endpoint: /mcp`，启用 2025/2026 标准 **Streamable HTTP** 传输协议（替代已弃用的旧版 SSE MCP）。
  2. 在 `ZhiguangDiagnosticsTools` 中，只需用 `@Tool` 和 `@ToolParam` 标注普通 Java 方法，再通过 `MethodToolCallbackProvider.builder().toolObjects(tools).build()` 注册为 Bean，Spring AI 就会自动把 Java 方法签名与注解转成标准 JSON Schema 并通过 `/mcp` 端点对外暴露。
  3. 业务价值：以后企业里新增任何诊断工具（如查 ES、查 Arthas），**`aegis-runtime` 一行代码都不用改**，重启或动态刷新即可自动发现新工具。

### 2. 下游幂等台账：`TargetFaultRegistry.java`
- **源码位置**：`aegis-mcp-target/src/main/java/com/aegisops/mcptarget/state/TargetFaultRegistry.java`
- **学习点**：`executeIdempotentRollback` 使用 `ConcurrentHashMap.computeIfAbsent(idempotencyKey, ...)` 保证即便上游因为网络抖动或崩溃重放投递了两次相同 `idempotencyKey`，底层真实的 `rollbackExecutionCount` 也严格只加一次。

---

## 三、`aegis-mock-llm`：OpenAI 协议替身与混沌测试底座

- **源码位置**：
  - `aegis-mock-llm/src/main/java/com/aegisops/mockllm/controller/MockChatController.java`
  - `aegis-mock-llm/src/main/java/com/aegisops/mockllm/chaos/ChaosState.java`
- **核心设计思路**：
  1. **完全对齐 OpenAI `/v1/chat/completions` 协议**：包括 `choices[0].message.tool_calls`、`finish_reason: "tool_calls" / "stop"`、`usage` 字段以及 `stream: true` 时的 `data: {...}\n\n` + `data: [DONE]` SSE 格式。
  2. **为什么它能让你的开发和面试降维打击？**
     - 开发期不需要花一分钱调外部 API，就能稳定跑通多轮 ReAct、429 限流、死循环陷阱、Prompt 注入等边界测试；
     - 在 `aegis-runtime` 的 `application.yml` 里，只需把 `AEGIS_LLM_BASE_URL` 改成 DeepSeek / 通义千问 / OpenAI 兼容地址并填入 `AEGIS_LLM_API_KEY`，**零代码改动即可切到真实大模型**！

---

## 四、`aegis-runtime`：自研核心运行时内核（重点精读！）

### 1. 线程与并发背压：`RuntimeExecutorConfig.java`
- **源码位置**：`aegis-runtime/src/main/java/com/aegisops/runtime/config/RuntimeExecutorConfig.java`
- **为什么既有 Virtual Threads 又要加 `Semaphore`？**
  - JDK 21 虚拟线程创建成本极低（可轻松建上万个），适合 LLM/MCP 这类高 I/O 阻塞场景；
  - **但虚拟线程不是无限资源的银弹**！如果不加背压限制，突发流量会同时打出上万个 HTTP/DB 连接把下游连接池打死。
  - 所以我们在虚拟线程上层挂了一个 `Semaphore(64, true)` 作为**并发舱壁门阀（Bulkhead）**，把最大在途 I/O 牢牢锁在安全水位内。

### 2. 代码级安全护轨：`ToolRiskRegistry.java` & `PolicyGuard.java`
- **源码位置**：`aegis-runtime/src/main/java/com/aegisops/runtime/guard/`
- **三大设计铁律**：
  1. **Fail-Safe（默认拒绝原则）**：在 `ToolRiskRegistry.resolveRiskLevel()` 中，任何未显式白名单登记的未知工具一律按最高风险 `L2_HIGH_WRITE` 处理；
  2. **绝不信任 Prompt 拦截高危动作**：当模型请求 `rollback_service_release` 时（哪怕是因为日志里的间接 Prompt 注入导致模型被洗脑），`PolicyGuard` 在代码层无条件返回 `REQUIRE_APPROVAL`，强制状态机进入 `WAITING_APPROVAL` 挂起；
  3. **Canonical 签名死循环熔断**：`seenSignatures.add(signature)` 一旦返回 `false`，立即切断循环并返回 `DEAD_LOOP_CIRCUIT_BREAKER`，防止模型陷入死循环把单任务 Token 预算烧光。

### 3. 混合编排核心：`HybridAgentEngine.java`
- **源码位置**：`aegis-runtime/src/main/java/com/aegisops/runtime/engine/HybridAgentEngine.java`
- **精读 4 个关键代码段**：
  1. **阶段一 `TRIAGING`（确定性并行 Workflow）**：
     ```java
     CompletableFuture<TriageBranchResult> metricsFuture = executeTriageBranchAsync(
             runId, 1, "workflow:query_service_metrics", "query_service_metrics", metricsArgs);
     CompletableFuture<TriageBranchResult> logsFuture = executeTriageBranchAsync(
             runId, 1, "workflow:query_recent_error_logs", "query_recent_error_logs", logsArgs);
     CompletableFuture.allOf(metricsFuture, logsFuture).join();
     ```
     - 两个确定性必查工具直接并行扇出，不浪费大模型轮次；
     - 挂 `.orTimeout(triageToolTimeoutMs, MILLISECONDS).exceptionally(...)` 实现单工具超时优雅降级（Partial Failure）；
     - 预分配确定性 `subKey`（`"workflow:query_service_metrics"`），为 Phase 2 MySQL Checkpoint 的**子分支级增量 Replay** 埋好标准契约。
  2. **间接 Prompt 注入数据边界**：
     - `buildInitialUserPrompt()` 把错误日志严格包裹在 `<untrusted_log_data>...</untrusted_log_data>` 标签内，并在 System Prompt 中声明其为纯被动数据。
  3. **核心防夺权开关（Spring AI 1.1 最关键的一行）**：
     ```java
     OpenAiChatOptions chatOptions = OpenAiChatOptions.builder()
             .internalToolExecutionEnabled(false) // 禁止 Spring AI 黑盒自动执行工具
             .toolCallbacks(availableTools)
             .build();
     ```
     - 这一行把工具定义 Schema 发给模型，但在模型返回 `tool_calls` 后立刻把控制权交回我们的 `for (int turn = 0; turn < maxSteps; turn++)` 循环，让 `PolicyGuard`、预算检查、步骤审计与人工审批挂起能够 100% 介入。
  4. **工具响应回灌**：
     - 通过 `ToolResponseMessage.builder().responses(toolResponses).build()` 将允许执行的 `L0_READ` 工具结果拼回对话历史 `messages`，进入下一轮推理，直到模型输出最终 JSON 诊断结论或触发挂起/熔断。

---

## 五、Phase 1 自测思考题（合上文档试着口述一遍）

1. 如果面试官问：“你用了 Spring AI，怎么防止它在框架内部自动把高危工具给执行了？” —— 怎么答？
2. 如果面试官问：“LLM 两次传参 JSON 字段顺序不一样，你的幂等键和死循环检测会失效吗？” —— 怎么答？
3. 为什么我们在 Phase 1 的 `TRIAGING` 阶段要用 `CompletableFuture` + `orTimeout` + `exceptionally`，而不是直接让 ReAct Agent 自己去调这两个工具？
4. 为什么虚拟线程不能直接取代 `Semaphore` 和连接池上限控制？
