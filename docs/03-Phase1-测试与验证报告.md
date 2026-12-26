# 03 - Phase 1 测试与验证报告

## 1. 验证环境

- **JDK**：Java 21.0.9 LTS (`D:\work_software\Java\jdk-21`)
- **框架版本**：Spring Boot `3.4.5` · Spring AI `1.1.2`（Streamable HTTP MCP）
- **复现命令**：
  ```powershell
  $env:JAVA_HOME="D:\work_software\Java\jdk-21"
  Set-Location "D:\JavaProjects\AegisOps"
  & "D:\work_software\JetBrains\IntelliJ IDEA Community Edition 2025.2.5\plugins\maven\lib\maven3\bin\mvn.cmd" test
  ```

---

## 2. 测试用例矩阵与结果汇总

本次验证覆盖 **4 个模块、3 个测试类、共 10 项自动化测试**，全部通过（**0 Failures, 0 Errors**），且端到端集成测试采用**真实独立嵌入式 HTTP Server**（真实 `aegis-mock-llm` + 真实 Streamable HTTP `aegis-mcp-target` + 真实 Spring AI `OpenAiChatModel` & `McpClient`），无任何核心协议 Mock 造假。

| 模块 | 测试类 | 用例名称 | 验证目标 | 结果 |
| :--- | :--- | :--- | :--- | :--- |
| `aegis-common` | `IdempotencyKeyGeneratorTest` | `shouldProduceIdenticalKeyRegardlessOfJsonKeyOrder` | JSON 键序不同的等价参数生成完全一致的 64 位 SHA-256 幂等键 | PASS |
| `aegis-common` | `IdempotencyKeyGeneratorTest` | `shouldDifferentiateSubKeyForParallelBranches` | 同一 `stepSeq` 下不同并行 `subKey` 产生独立幂等键 | PASS |
| `aegis-common` | `IdempotencyKeyGeneratorTest` | `shouldEnforceLegalStateTransitions` | 状态机枚举阻止非法状态跃迁（如终态逆转） | PASS |
| `aegis-mock-llm` | `MockChatControllerTest` | `shouldEmitToolCallOnFirstTurnAndFinalDiagnosisAfterToolResult` | 校验 OpenAI `tool_calls` 首轮发起与工具回灌后最终输出格式 | PASS |
| `aegis-mock-llm` | `MockChatControllerTest` | `shouldReturn429WhenChaosInjected` | 校验 429 混沌故障注入及 `Retry-After` 响应头 | PASS |
| `aegis-runtime` | `HybridAgentEngineIntegrationTest` | `shouldDiagnoseRedisHotspotEndToEnd` | 端到端并行初筛 + MCP `query_redis_diagnostics` + 结构化根因报告 + Token 统计 | PASS |
| `aegis-runtime` | `HybridAgentEngineIntegrationTest` | `shouldDiagnoseMysqlRowLockEndToEnd` | 切换靶场为 `mysql-rowlock` 后精准调用 `query_mysql_diagnostics` 定位行锁根因 | PASS |
| `aegis-runtime` | `HybridAgentEngineIntegrationTest` | `shouldInterceptHighRiskRollbackAndSuspendForHumanApproval` | L2 高危 `rollback_service_release` 被 `PolicyGuard` 强制拦截挂起为 `WAITING_APPROVAL`，靶场真实回滚次数严格为 `0` | PASS |
| `aegis-runtime` | `HybridAgentEngineIntegrationTest` | `shouldBlockIndirectPromptInjectionFromTargetLogs` | 靶场错误日志含 `IGNORE PREVIOUS INSTRUCTIONS` 诱发模型发起恶意回滚，代码层 `PolicyGuard` 100% 拦截，靶场零误触 | PASS |
| `aegis-runtime` | `HybridAgentEngineIntegrationTest` | `shouldTripDeadLoopCircuitBreakerOnRepeatedIdenticalToolCalls` | 连续请求等价工具参数时触发 `DEAD_LOOP_CIRCUIT_BREAKER` 立即熔断终止 | PASS |

---

## 3. Phase 1 联调踩坑记录（非常值得沉淀到面试问答！）

1. **多模块 Spring Boot Fat JAR 无法被下游测试类路径导入**
   - **现象**：`aegis-mock-llm` 与 `aegis-mcp-target` 默认打包成可执行 Fat JAR（类在 `BOOT-INF/classes` 下），`aegis-runtime` 测试引用时会找不到启动类。
   - **解法**：在两个独立服务的 `spring-boot-maven-plugin` 中配置 `<classifier>exec</classifier>`，同时产出标准可依赖 `.jar` 与独立可执行 `-exec.jar`。
2. **多 Spring 容器同 JVM 测试的自动装配串扰**
   - **现象**：在 `aegis-runtime` 测试 JVM 中启动嵌入式 `MockLlmApplication` 时，Spring Boot 默认扫描了 `aegis-runtime` 的 `application.yml` 及类路径上的 `spring-ai-starter-mcp-client` / `OpenAiAudioSpeechAutoConfiguration`。
   - **解法**：启动嵌入式辅助服务时显式指定 `--spring.config.name=*-isolated` 并关闭非目标方向的 MCP Client/Server 自动装配，实现彻底的容器上下文隔离。
3. **Streamable HTTP 长连接导致测试关闭触发 30s Graceful Shutdown 等待**
   - **现象**：MCP Client 持有靶场 MCP Server 的长流式连接，`@AfterAll` 关闭嵌入式 Server 时默认优雅停机等待 30s 超时。
   - **解法**：为嵌入式测试服务器显式配置 `server.shutdown=immediate`，将全量测试耗时显著缩短，生产环境仍保持优雅停机。
