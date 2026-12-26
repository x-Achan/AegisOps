# 02 - Spring AI 1.1 与 MCP 协议深度剖析

## 一、本章学习目标与知识衔接

* **你已有的基础**：用过 HTTP REST 接口（JSON 请求/响应），熟悉 Spring Boot 的 `@RestController` 和 Bean 注入。
* **本章要彻底吃透的新知识**：
  1. 大模型 **Tool Calling（函数调用）** 底层到底发生了什么？（破除“AI 自己会调代码”的神秘感）；
  2. 为什么必须关闭 Spring AI 的 **`internalToolExecutionEnabled(false)`**？（全项目最核心的一行开关）；
  3. **MCP（Model Context Protocol）** 是什么？**Streamable HTTP** 相比旧版 SSE 强在哪？
  4. `aegis-mcp-target` 如何零侵入把 7 个 Java 方法暴露成标准 MCP 工具，以及 `McpToolInvoker` 如何动态发现和调用它们；
  5. `aegis-mock-llm` 如何用 200 行 Java 伪装成 OpenAI / DeepSeek 服务器，支持零成本混沌测试。

---

## 二、前置零基础补课：破除 Tool Calling 与 MCP 的神秘感

### 1. 大模型真的“自己调用了”你的 Java 代码吗？
**绝对不是！** 大模型本质上只是一个**“吃进 JSON 文本、吐出 JSON 文本”的无状态 HTTP 接口**，它碰不到你的服务器、查不了你的 MySQL、也执行不了任何代码。

所谓的 **Tool Calling（Function Calling）**，其实是下面这场**“两轮 HTTP 乒乓球”**：

```text
【第 1 轮 HTTP 请求：你 -> 大模型】
POST /v1/chat/completions
{
  "model": "deepseek-chat",
  "messages": [
    {"role": "user", "content": "知光社区缓存命中率暴跌到 61.3%，帮我排查"}
  ],
  "tools": [   <-- ★ 你把本地/MCP 有哪些工具、每个工具要传什么 JSON 参数(Schema)全告诉模型
    {
      "type": "function",
      "function": {
        "name": "query_redis_diagnostics",
        "description": "Inspect Redis hotspot keys...",
        "parameters": {"type": "object", "properties": {"serviceName": {"type": "string"}}}
      }
    }
  ]
}

【第 1 轮 HTTP 响应：大模型 -> 你】
{
  "choices": [{
    "finish_reason": "tool_calls",   <-- ★ 模型没有直接给答案，而是“建议”你帮它调这个工具！
    "message": {
      "role": "assistant",
      "content": null,
      "tool_calls": [{
        "id": "call_redis_1",
        "type": "function",
        "function": {
          "name": "query_redis_diagnostics",
          "arguments": "{\"serviceName\":\"zhiguang-community\"}"
        }
      }]
    }
  }]
}

【中间步骤：你的 Java 代码在本地/MCP 真正执行了工具，拿到结果】
结果：{"hotKeys":[{"key":"cnt:post:9527","qps":18200,"status":"EXPIRED_AND_STAMPEDING"}]}

【第 2 轮 HTTP 请求：你把工具结果拼进 messages，再发给大模型】
{
  "messages": [
    {"role": "user", "content": "..."},
    {"role": "assistant", "tool_calls": [...]},          <-- 保留第 1 轮模型的请求
    {"role": "tool", "tool_call_id": "call_redis_1",     <-- ★ 把结果按 tool_call_id 对齐喂回去
     "content": "{\"hotKeys\":[{\"key\":\"cnt:post:9527\"...}]}"}
  ]
}

【第 2 轮 HTTP 响应：大模型 -> 你】
{
  "choices": [{
    "finish_reason": "stop",         <-- ★ 证据够了，模型输出最终诊断结论！
    "message": {
      "role": "assistant",
      "content": "{\"rootCause\":\"Redis 热点 Key cnt:post:9527 过期击穿...\"}"
    }
  }]
}
```

**看懂这张报文流，你就看懂了 90% 的 AI Agent 底层本质！**

### 2. MCP（Model Context Protocol）到底是什么？
用最通俗的一句话类比：**MCP 就是大模型世界的「USB-C 统一接口」**。
* **没有 MCP 之前**：如果公司有 5 个业务系统（监控、日志、MySQL 诊断、发布平台、工单系统）和 3 个 Agent 平台，每对接一次都要手写 HTTP Client、手写 JSON Schema、手写鉴权适配（`M × N` 爆炸）。
* **有了 MCP 之后**：每个业务系统只需按 MCP 标准暴露一个统一端点（`/mcp`），任何 MCP Client（如我们的 `aegis-runtime`、Claude Desktop、Cursor）连上去后，先发一个标准的 `tools/list` 协议帧就能**自动发现对方有哪些工具、参数 Schema 是什么**，再发 `tools/call` 就能标准执行！
* **为什么用 Streamable HTTP 而不是旧版 SSE？**
  * 2024 年早期 MCP 用的是“分离式 SSE”：客户端得先建一条长连接 `GET /sse` 收推送，再往另一个临时地址 `POST /messages?sessionId=xxx` 发请求——在多实例 Nginx 负载均衡下极容易把 POST 路由到没有持有 SSE 会话的另一台机器导致 404！
  * 2025/2026 MCP 新规范推出了 **Streamable HTTP**：统一收口到单一端点 `/mcp`，普通短请求直接 HTTP POST 拿 JSON 回来，只有需要服务端流式推送进度时才按需升级为流式响应，**对负载均衡与云原生水平扩展极其友好**。Spring AI 1.1 原生支持 `spring.ai.mcp.server.protocol: STREAMABLE`。

---

## 三、反例推演：如果直接用 Spring AI 默认配置，会踩哪 2 个致命大坑？

```text
❌ 反例 1：直接用 Spring AI 默认的 ChatClient.prompt().tools(...).call()
   Spring AI 默认开启了 internalToolExecutionEnabled = true！
   当你调用 chatModel.call() 时，Spring AI 会在框架内部的 while 循环里：
   自动发给模型 -> 自动解析 tool_calls -> 自动把 rollback_service_release 给执行了 -> 自动再喂给模型！
   后果：
   1. 你的代码级 PolicyGuard 被彻底绕过！高危回滚直接执行了，人工审批形同虚设！
   2. 你的每步 Checkpoint 和 Write-Ahead 幂等日志完全插不进去！
   3. 一旦模型陷入死循环，框架内部死磕直到超时或烧光余额！

❌ 反例 2：直接连真实大模型做开发、单测和并发压测
   1. 每次改一行状态机代码跑一遍单测就要花钱 + 等 15 秒；
   2. 真实模型输出有随机性，你根本没法稳定复现“第 2 轮返回 429 限流”、“连续两次调相同工具触发死循环”、“被日志 Prompt 注入诱发恶意回滚”这些边界场景；
   3. 200 并发压测如果打真 OpenAI/DeepSeek，还没测完账号就欠费封禁了。
```

---

## 四、核心源码逐行拆解

### 1. 靶场服务端（`aegis-mcp-target`）：如何 10 行配置暴露标准 Streamable HTTP MCP？

先看配置文件 `aegis-mcp-target/src/main/resources/application.yml`：
```yaml
server:
  port: ${AEGIS_MCP_TARGET_PORT:18082}
spring:
  ai:
    mcp:
      server:
        name: zhiguang-target-mcp
        version: 1.0.0
        protocol: STREAMABLE         # ★ 显式启用 2025/2026 标准 Streamable HTTP（避开已弃用的旧版 SSE）
        type: SYNC                   # 与 Spring MVC (Tomcat) 同步栈匹配
        streamable-http:
          mcp-endpoint: /mcp         # 统一协议端点
```

再看工具注册类 `McpServerConfig.java`（第 11–17 行）：
```java
@Configuration
public class McpServerConfig {
    @Bean
    public ToolCallbackProvider zhiguangToolCallbackProvider(ZhiguangDiagnosticsTools tools) {
        // 扫描 tools 对象上所有带 @Tool 注解的方法，自动反射生成 MCP 标准 JSON Schema
        return MethodToolCallbackProvider.builder()
                .toolObjects(tools)
                .build();
    }
}
```

再看 `ZhiguangDiagnosticsTools.java` 的 7 个工具设计（三大分组）：
1. **Observability（观测组，只读）**：
   * `query_service_metrics(serviceName)` — 返回 QPS、5xx、P99、连接池/缓存命中率；
   * `query_recent_error_logs(serviceName, limit)` — 返回最近错误日志（支持按 `TargetFaultRegistry` 切换 4 种真实感故障画像，含 `prompt-injection` 恶意日志！）。
2. **Infra-Diag（基础设施诊断组，只读）**：
   * `query_redis_diagnostics(serviceName)` — 暴露 `cnt:post:9527` 过期击穿、QPS 18200、`singleFlightBypassDetected=true`；
   * `query_mysql_diagnostics(serviceName)` — 暴露 `like_record` 行锁等待 199 次/分；
   * `query_recent_releases(serviceName)` — 暴露 6 分钟前发布的 `v2.4.2` 与稳定基线 `v2.4.1`。
3. **Action（高危变更组，写操作）**：
   * `rollback_service_release(serviceName, targetVersion, reason, idempotencyKey)` — 内部委托给 `TargetFaultRegistry.executeIdempotentRollback`，通过 `ConcurrentHashMap.computeIfAbsent(idempotencyKey, ...)` 保证下游**天然幂等**；
   * `query_action_status(idempotencyKey)` — 供第 5 章 R1 崩溃窗口恢复时反查下游是否已执行成功！

### 2. 运行时客户端（`aegis-runtime`）：如何发现 MCP 工具并收回 100% 控制权？

#### ① MCP Client 配置（`aegis-runtime/src/main/resources/application.yml`）
```yaml
spring:
  ai:
    mcp:
      client:
        enabled: ${AEGIS_MCP_ENABLED:true}
        type: SYNC
        streamable-http:
          connections:
            zhiguangTarget:
              url: ${AEGIS_MCP_TARGET_URL:http://localhost:18082}
              endpoint: /mcp
        toolcallback:
          enabled: true    # 自动把远端发现的 MCP 工具封装成 Spring AI 的 ToolCallbackProvider Bean
```

#### ② 工具调用抽象（`McpToolInvoker.java` 第 20–65 行）
为什么要再包一层 `ToolInvoker` 接口 + `McpToolInvoker`，而不是在 `HybridAgentEngine` 里直接调 Spring AI API？
```java
@Component
public class McpToolInvoker implements ToolInvoker {
    private final List<ToolCallbackProvider> callbackProviders;

    @Override
    public String invoke(String toolName, String argumentsJson) {
        ToolCallback callback = findCallback(toolName)
                .orElseThrow(() -> new IllegalArgumentException("MCP tool not found: " + toolName));
        String safeArgs = (argumentsJson == null || argumentsJson.isBlank()) ? "{}" : argumentsJson;
        return callback.call(safeArgs); // ★ 底层通过 Streamable HTTP POST /mcp 发送 tools/call 协议帧
    }

    private Optional<ToolCallback> findCallback(String requestedName) {
        List<ToolCallback> tools = listAvailableTools();
        // 1. 优先精确匹配
        for (ToolCallback cb : tools) {
            if (cb.getToolDefinition().name().equals(requestedName)) return Optional.of(cb);
        }
        // 2. 兼容 MCP Client 给工具名自动加命名空间前缀的场景（如 zhiguangTarget_query_redis_diagnostics）
        for (ToolCallback cb : tools) {
            String defName = cb.getToolDefinition().name();
            if (defName.endsWith("_" + requestedName) || requestedName.endsWith("_" + defName)) {
                return Optional.of(cb);
            }
        }
        return Optional.empty();
    }
}
```
> **细节品味**：注意 `findCallback` 里的第 2 步前缀兼容！不同版本的 MCP Client 在多 Server 接入时会自动给工具名拼上连接名前缀（防止两个 Server 都有同名工具），提前做好精确+后缀双匹配，能避免线上各种莫名其妙的 `tool not found`。

#### ③ 收回控制权的黄金一行（`HybridAgentEngine.java` 第 255–259 行）
```java
List<ToolCallback> availableTools = toolInvoker.listAvailableTools();
OpenAiChatOptions chatOptions = OpenAiChatOptions.builder()
        .internalToolExecutionEnabled(false) // ★ 核心！禁止 Spring AI 内部自动循环执行工具
        .toolCallbacks(availableTools)       // 但仍把所有 MCP 工具的 JSON Schema 发送给大模型！
        .build();
```
* **这一行的精妙之处**：它把“**告诉模型有哪些工具**”和“**谁来执行工具**”彻底解耦了！模型依然能正常看懂所有工具并输出 `tool_calls`，但 `chatModel.call(prompt)` 拿到 `tool_calls` 后立刻返回，把方向盘 100% 交回我们自己的 `for` 循环（接管 PolicyGuard、Checkpoint、Write-Ahead 幂等、审批挂起）。

### 3. `aegis-mock-llm`：怎么用 1 个 Controller 兼容真实 OpenAI / DeepSeek？

打开 `MockChatController.java`：
* **路由路径**：`@PostMapping(value = {"/v1/chat/completions", "/chat/completions"})` —— 完美对接 Spring AI `OpenAiChatModel` 默认发出的 `POST /v1/chat/completions`。
* **轮次判定原理（`decide(JsonNode messages)`）**：
  * 统计请求体 `messages` 数组中 `role == "tool"` 的消息条数 `toolMessageCount`：
    * `toolMessageCount == 0`（第 1 轮）：根据告警关键词路由场景，返回 `finish_reason = "tool_calls"`，请求对应 MCP 工具（例如 `query_redis_diagnostics` 或 `query_recent_releases`）；
    * `toolMessageCount >= 1`（工具结果已回灌）：返回 `finish_reason = "stop"` 的结构化 JSON 最终结论，或在 `high-risk-rollback` 场景下发起高危 `rollback_service_release` 测试拦截！
* **混沌故障注入（`ChaosState.java`）**：
  * 支持通过请求头（`X-Mock-Ttft-Ms`、`X-Mock-Fail-429`）或管理接口 `POST /mock/chaos` 动态注入 TTFT 延迟、429 限流概率与畸形 JSON 概率。
* **零代码切换真实 DeepSeek**：
  * 打开 `application-deepseek.yml`，仅仅把 `base-url` 从 `http://localhost:18081` 改为 `https://api.deepseek.com`、`model` 改为 `deepseek-chat`，**一行 Java 代码不用改**即可直连真实 DeepSeek-V3！

---

## 五、动手实验：IDEA Debug 断点追踪路线 1（亲眼看懂一次真实 MCP 调用）

按下面 4 步在 IDEA 里亲手单步走一遍，比看 10 篇博客都管用：

1. **打上 4 个关键断点**：
   * 断点 A：`HybridAgentEngine.java` → `executeDiagnosisFlow` 中 `OpenAiChatOptions.builder().internalToolExecutionEnabled(false)` 处（观察 `availableTools` 里已经通过 Streamable HTTP 自动拉取到了远端 7 个 MCP 工具的 JSON Schema！）；
   * 断点 B：`MockChatController.java` → `chatCompletions(...)` 入口（亲眼看 Spring AI 发过来的真实 OpenAI 请求 JSON，特别是 `tools` 数组和 `messages` 数组）；
   * 断点 C：`McpToolInvoker.java` → `invoke(String toolName, String argumentsJson)` 第 40 行（观察自研引擎接管 `toolCalls` 后准备发往远端 MCP 的参数）；
   * 断点 D：`ZhiguangDiagnosticsTools.java` → `queryRedisDiagnostics(...)` 第 103 行（观察请求真实跨 HTTP 到达了 `aegis-mcp-target` 的工具方法！）。
2. **启动调试**：打开 `HybridAgentEngineIntegrationTest.java`，找到 `shouldDiagnoseRedisHotspotEndToEnd`，点击方法左侧绿色小箭头选择 **Debug**。
3. **重点观察变量**：
   * 在断点 A 看 `availableTools.get(0).getToolDefinition().inputSchema()`；
   * 在断点 B 第一次命中时看 `messages` 只有 2 条（system + user），第二次命中时看 `messages` 变成了 4 条（多了 `assistant(tool_calls)` + `tool(返回结果)`）！

---

## 六、避坑与面试升华

* **⚠️ 当前短板**：
  1. 当前 `McpToolInvoker` 每次调用 `listAvailableTools()` 都会遍历 `callbackProviders`，在工具数量极多（如上百个）时可加本地短时缓存（如 Caffeine 30s TTL）避免重复遍历；
  2. 当前 MCP 连接地址配置在 `application.yml` 静态列表里，新增 MCP Server 需要重启或刷新配置。
* **📌 生产延伸**：
  * 在大厂企业级场景（如阿里内部百余个微服务），通过 **Nacos 3.0 MCP Registry** 或 **Higress AI Gateway** 将存量 Dubbo/HTTP 接口零侵入动态注册为 MCP Server，运行时动态感知上下线，无需改业务代码。
* **🎙️ 一句话面试话术**：
  > “我在协议层用 Spring AI 1.1 + Streamable HTTP MCP 实现多模型和企业工具的标准化接入，但通过显式关闭 `internalToolExecutionEnabled(false)` 把 ReAct 循环的控制权 100% 收回自研运行时，确保任何工具调用都必须经过代码级 PolicyGuard、Checkpoint 落盘与幂等校验，框架绝不能黑盒越权执行。”
