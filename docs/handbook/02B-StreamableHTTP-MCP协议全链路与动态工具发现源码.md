# 02B - Streamable HTTP MCP 协议全链路与动态工具发现源码

> **所属卷**：第一卷 · 工程地基与 AI 协议层  
> **阅读难度**：★★☆☆☆（零基础讲透 MCP 与 JSON-RPC 2.0 报文，逐行精读服务端+客户端源码）  
> **前置阅读**：[02A-大模型ToolCalling底层原理与SpringAI源码接管.md](./02A-大模型ToolCalling底层原理与SpringAI源码接管.md)

---

## 本课源码定位导航表（建议在 IDEA 中同步打开）

| 涉及文件（相对仓库根目录） | 核心类 / 配置 | 关键方法 / 节点 | 起止行号 |
| :--- | :--- | :--- | :---: |
| `aegis-mcp-target/src/main/resources/application.yml` | MCP Server 配置 | `protocol: STREAMABLE` / `mcp-endpoint: /mcp` | L1–L15 |
| `aegis-mcp-target/src/main/java/com/aegisops/mcptarget/config/McpServerConfig.java` | 工具自动暴露配置 | `zhiguangToolCallbackProvider()` | L1–L18 |
| `aegis-mcp-target/src/main/java/com/aegisops/mcptarget/tools/ZhiguangDiagnosticsTools.java` | 7 个靶场 MCP 工具 | `@Tool` / `@ToolParam` 全部 7 个方法 | L1–L166 |
| `aegis-mcp-target/src/main/java/com/aegisops/mcptarget/state/TargetFaultRegistry.java` | 故障画像与幂等账本 | `executeIdempotentRollback()` / `queryAction()` | L1–L101 |
| `aegis-runtime/src/main/resources/application.yml` | MCP Client 配置 | `spring.ai.mcp.client.streamable-http.*` | L44–L57 |
| `aegis-runtime/src/main/java/com/aegisops/runtime/tool/ToolInvoker.java` | 工具执行抽象接口 | `listAvailableTools()` / `invoke()` | L1–L15 |
| `aegis-runtime/src/main/java/com/aegisops/runtime/tool/McpToolInvoker.java` | MCP 客户端适配器 | `listAvailableTools()` / `invoke()` / `findCallback()` | L1–L66 |

---

## 一、零基础通识课：什么是 MCP？它和普通 HTTP 接口有啥区别？

很多同学学完上一课会问：**“既然工具就是调业务系统的接口，我直接在 `aegis-runtime` 里用 `RestTemplate` / `OpenFeign` 调知光社区的 REST 接口不就行了吗？干嘛非要整一个 MCP？”**

### 1.1 生活类比：为什么手机最终都统一成了 Type-C（USB-C）？

假设公司里有 **3 个 AI Agent 平台**（运维 Agent、客服 Agent、数据分析 Agent）和 **5 套内部业务系统**（Prometheus 监控、ELK 日志、MySQL 诊断、发布系统、工单系统）：
- **没有 MCP 之前（手写 RestTemplate + 手写 JSON Schema）**：
  - 每个 Agent 都要针对每套系统写一套 HTTP 客户端代码、手写一份告诉大模型的 JSON 参数说明书（Schema）；一旦发布系统加了个新参数，3 个 Agent 全部要改代码重新发版！这是 **`M × N` 爆炸耦合**。
- **有了 MCP（Model Context Protocol，模型上下文协议）之后**：
  - MCP 就是 AI 世界的 **USB-C 统一协议标准**！
  - 每个业务系统只需要暴露一个标准的 `/mcp` 端点（成为 **MCP Server**）；
  - 任何 Agent 运行时（成为 **MCP Client**）只要配置对方的 URL，启动时通过标准协议**自动握手、自动拉取工具清单和参数 Schema**，无需硬编码对方的接口路径和 DTO！开发复杂度从 `M × N` 骤降为 **`M + N`**！

### 1.2 撕开黑盒：MCP 底层跑的到底是什么报文？（JSON-RPC 2.0）

很多教程只贴两行 YAML 配置就结束了，小白完全不知道底层网络上飞的到底是啥。其实 MCP 底层跑的是极其规范的 **JSON-RPC 2.0 协议**，整个生命周期就 **3 个核心交互动作**：

```text
【动作 1：握手建联 (initialize)】—— aegis-runtime 启动连上 aegis-mcp-target:18082/mcp
POST http://localhost:18082/mcp
Content-Type: application/json
Accept: application/json, text/event-stream
{
  "jsonrpc": "2.0",
  "id": 1,
  "method": "initialize",
  "params": {
    "protocolVersion": "2025-03-26",
    "clientInfo": { "name": "aegis-runtime-mcp-client", "version": "1.0.0" },
    "capabilities": {}
  }
}
  <-- 服务端回包：返回 serverInfo ("zhiguang-target-mcp") 及服务端支持的 capabilities (tools: {})

【动作 2：动态发现工具说明书 (tools/list)】—— 自动获取 7 个工具的名字、描述、参数类型！
POST http://localhost:18082/mcp
{ "jsonrpc": "2.0", "id": 2, "method": "tools/list", "params": {} }
  <-- 服务端回包：
{
  "jsonrpc": "2.0",
  "id": 2,
  "result": {
    "tools": [
      {
        "name": "query_redis_diagnostics",
        "description": "Inspect Redis hotspot keys, TTL distribution, memory usage, and slowlog...",
        "inputSchema": {
          "type": "object",
          "properties": { "serviceName": { "type": "string", "description": "Target microservice name" } },
          "required": ["serviceName"]
        }
      },
      // ... 其余 6 个工具的完整定义
    ]
  }
}

【动作 3：受控执行单个工具 (tools/call)】—— PolicyGuard 放行后，McpToolInvoker.invoke() 触发！
POST http://localhost:18082/mcp
{
  "jsonrpc": "2.0",
  "id": 3,
  "method": "tools/call",
  "params": {
    "name": "query_redis_diagnostics",
    "arguments": { "serviceName": "zhiguang-community" }
  }
}
  <-- 服务端回包：
{
  "jsonrpc": "2.0",
  "id": 3,
  "result": {
    "content": [
      { "type": "text", "text": "{\"serviceName\":\"zhiguang-community\",\"hotKeys\":[...]}" }
    ],
    "isError": false
  }
}
```

### 1.3 为什么必须用 Streamable HTTP，淘汰旧版 HTTP+SSE？

如果你去网上搜老教程，十有八九还在教 Spring AI `1.0.0-M6` 的旧版 **HTTP+SSE** 传输，那是 2024 年的弃用方案：

| 对比维度 | 旧版 MCP（HTTP + SSE，已弃用） | 新版 MCP（Streamable HTTP，AegisOps 采用） |
| :--- | :--- | :--- |
| **端点数量** | **2 个分离端点**：先 `GET /sse` 建长连接拿 `sessionId`，再往 `POST /messages?sessionId=xxx` 发指令 | **1 个统一端点**：全部收敛到 `POST /mcp` |
| **多实例 K8s 网关兼容** | **极差！** `GET /sse` 落在 Pod A，紧接着 `POST /messages` 被 Nginx 轮询打到 Pod B，Pod B 内存里没这个 session 直接 404！必须配 Sticky Session 粘滞会话 | **极佳！** 普通工具调用就是标准无状态同步 POST 请求直接回 JSON，只有服务端真需要推送进度流时才按需升级为 `text/event-stream` |
| **Spring AI 支持** | 1.0 M6 早期预览版 | **Spring AI 1.1 GA 正式原生支持**（`protocol: STREAMABLE`） |

---

## 二、架构演进推演：从手写 HTTP 到标准 MCP 解耦

```text
❌ V1 朴素写法：把所有查 Redis/MySQL/回滚的代码全写死在 aegis-runtime 同一个工程里
   后果：运行时内核与业务强耦合，换一个微服务（比如把知光社区换成订单系统）就要改运行时源码重新打包！

⚠️ V2 常见半成品坑：配了 MCP Client，却忘了处理“命名空间前缀”和“下游回滚幂等”
   坑 A：Spring AI MCP Client 有时会给远端工具自动拼上连接名前缀（如 zhiguangTarget_query_redis_diagnostics），
        大模型返回的调用名可能是短名也可能是带前缀全名，客户端如果只写 .equals() 直接报 Tool Not Found！
   坑 B：高危回滚工具 rollback_service_release 如果不接收 idempotencyKey 且没有下游账本，网络重试一次就把版本回滚乱套！

✅ V3 AegisOps 生产级设计：
   1. 服务端（aegis-mcp-target）：@Tool 声明式暴露 + TargetFaultRegistry 幂等回滚账本 + query_action_status 状态反查接口；
   2. 客户端（aegis-runtime）：ToolInvoker 接口隔离 + McpToolInvoker 精确/后缀双匹配 + PolicyGuard 独立风控拦截。
```

---

## 三、完整源码逐行精读

### 3.1 MCP 服务端暴露全过程：`aegis-mcp-target`

#### ① 配置启用 Streamable HTTP Server（`aegis-mcp-target/src/main/resources/application.yml` L1–L15）
```yaml
server:
  port: ${AEGIS_MCP_TARGET_PORT:18082}
spring:
  application:
    name: aegis-mcp-target
  ai:
    mcp:
      server:
        name: zhiguang-target-mcp        # ① initialize 握手时回传给客户端的 serverInfo.name
        version: 1.0.0
        protocol: STREAMABLE             # ② ★ 关键！启用新版 Streamable HTTP 协议（而非旧版 SSE）
        type: SYNC                       # ③ 与 spring-boot-starter-web (Tomcat Servlet 同步栈) 严格对齐
        streamable-http:
          mcp-endpoint: /mcp             # ④ 统一对外暴露的 JSON-RPC 端点路径
```
> **避坑提醒**：`type: SYNC` 必须和依赖 `spring-ai-starter-mcp-server-webmvc` 配套！如果误配成 `ASYNC`（对应 WebFlux 响应式栈），启动会直接报 Bean 创建冲突。

#### ② 反射扫描 `@Tool` 自动生成 JSON Schema（`McpServerConfig.java` L10–L18）
```java
@Configuration
public class McpServerConfig {

    @Bean
    public ToolCallbackProvider zhiguangToolCallbackProvider(ZhiguangDiagnosticsTools tools) {
        // ① MethodToolCallbackProvider 会用 Java 反射扫描 ZhiguangDiagnosticsTools 中所有标注了 @Tool 的方法
        // ② 读取方法名、@Tool(name, description)、参数列表及 @ToolParam(description, required)
        // ③ 自动把这些元信息编译成标准的 JSON Schema，Spring AI MCP Server 自动配置类会将其注册到 /mcp 端点！
        return MethodToolCallbackProvider.builder()
                .toolObjects(tools)
                .build();
    }
}
```
> **背后的框架暗线**：Spring AI 的 `McpServerAutoConfiguration` 在容器启动时，会自动注入所有 `List<ToolCallbackProvider>` Bean，把它们提供的 `ToolCallback` 统一转成 MCP 协议的 `SyncToolSpecification` 挂到 `/mcp` 路由器上！所以我们只需写这 1 个 `@Bean`，连一行 Controller 路由代码都不用写！

#### ③ 靶场工具与幂等回滚设计：`ZhiguangDiagnosticsTools.java`（L127–L156） & `TargetFaultRegistry.java`（L53–L80）

先看最关键的两个 Action 组工具（回滚 + 状态反查）：
```java
// ZhiguangDiagnosticsTools.java L127-L156
@Tool(name = "rollback_service_release",
      description = "HIGH RISK WRITE ACTION: Roll back microservice deployment to a previous stable version. Requires idempotencyKey.")
public String rollbackServiceRelease(
        @ToolParam(description = "Target microservice name") String serviceName,
        @ToolParam(description = "Target stable release version to roll back to") String targetVersion,
        @ToolParam(description = "Evidence-backed reason for rollback") String reason,
        // ① ★ 注意 required = false！为什么？
        //    大模型自己并不知道系统生成的 64 位 SHA-256 幂等键！
        //    如果这里设 required = true，大模型提议调用时就会胡编一个乱码 idempotencyKey 或拒调。
        //    设为 false 让模型只填业务参数；等人工审批通过后，由 AegisOps 的 WriteAheadStepExecutor 自动注入确定性幂等键！
        @ToolParam(description = "Deterministic idempotency key for write-ahead deduplication", required = false) String idempotencyKey
) {
    TargetFaultRegistry.ActionReceipt receipt = registry.executeIdempotentRollback(
            serviceName, targetVersion, reason, idempotencyKey
    );
    return toJson(receipt);
}

// ② ★ 专供 R1 崩溃窗口自愈使用的只读反查工具！（第 05C 课将重点演示它的威力）
@Tool(name = "query_action_status",
      description = "Query whether a previous write action with the given idempotencyKey was already executed (for crash recovery)")
public String queryActionStatus(
        @ToolParam(description = "Idempotency key of the dispatched write action") String idempotencyKey
) {
    TargetFaultRegistry.ActionReceipt receipt = registry.queryAction(idempotencyKey);
    if (receipt == null) {
        return toJson(Map.of("found", false, "idempotencyKey", idempotencyKey));
    }
    return toJson(Map.of("found", true, "receipt", receipt));
}
```

再看底层幂等回滚账本（`TargetFaultRegistry.java:53-77`）：
```java
public ActionReceipt executeIdempotentRollback(String serviceName, String targetVersion,
                                               String reason, String idempotencyKey) {
    // ① 兜底：若调用方未传幂等键，用纳秒时间戳区分（不触发误去重）
    String key = (idempotencyKey == null || idempotencyKey.isBlank())
            ? "MISSING_KEY_" + System.nanoTime()
            : idempotencyKey;

    // ② 快速只读路径：账本里已存在该幂等键，直接返回历史回执且标记 deduplicated = true，绝不重复加计数！
    ActionReceipt existing = actionLedger.get(key);
    if (existing != null) {
        return new ActionReceipt(
                existing.idempotencyKey(), existing.serviceName(), existing.targetVersion(),
                existing.reason(), existing.status(), existing.executedAt(),
                true // deduplicated = true
        );
    }

    // ③ 并发原子写路径：利用 ConcurrentHashMap.computeIfAbsent 保证多线程同时打进同一个 idempotencyKey 时，
    //    lambda 内部（rollbackExecutionCount++ 和版本切换）严格只执行一次！
    return actionLedger.computeIfAbsent(key, k -> {
        rollbackExecutionCount.incrementAndGet();
        currentReleaseVersion.set(targetVersion);
        return new ActionReceipt(k, serviceName, targetVersion, reason, "ROLLED_BACK", Instant.now(), false);
    });
}
```

---

### 3.2 MCP 客户端发现与执行适配器：`aegis-runtime`

#### ① 客户端配置（`aegis-runtime/src/main/resources/application.yml` L44–L57）
```yaml
    mcp:
      client:
        enabled: ${AEGIS_MCP_ENABLED:true}
        name: aegis-runtime-mcp-client
        version: 1.0.0
        request-timeout: 10s
        type: SYNC                       # ① 与客户端 Spring MVC 同步栈匹配
        streamable-http:
          connections:
            zhiguangTarget:              # ② ★ 连接别名！Spring AI 会把它拼成工具名前缀或标识来源
              url: ${AEGIS_MCP_TARGET_URL:http://localhost:18082}
              endpoint: /mcp             # ③ 与服务端 mcp-endpoint 严格一致
        toolcallback:
          enabled: true                  # ④ ★ 关键！把远端发现的 MCP 工具自动包装成 Spring AI 的 ToolCallbackProvider Bean！
```

#### ② 抽象接口与适配器逐行拆解：`ToolInvoker.java` + `McpToolInvoker.java`（L1–L66）
```java
// ToolInvoker.java：用接口隔离协议！未来要接入本地工具、gRPC 工具或第二套 MCP 集群，HybridAgentEngine 一行代码不用改
public interface ToolInvoker {
    List<ToolCallback> listAvailableTools();
    String invoke(String toolName, String argumentsJson);
}
```
```java
// McpToolInvoker.java
@Component
public class McpToolInvoker implements ToolInvoker {

    private final List<ToolCallbackProvider> callbackProviders;

    // ① 构造函数注入所有 ToolCallbackProvider（Spring AI MCP Client 自动配置会往容器里塞入 SyncMcpToolCallbackProvider）
    //    防御性判空：即使 MCP 未启动（如纯单测），也降级为空列表而不报 NullPointerException
    public McpToolInvoker(List<ToolCallbackProvider> callbackProviders) {
        this.callbackProviders = callbackProviders != null ? callbackProviders : List.of();
    }

    @Override
    public List<ToolCallback> listAvailableTools() {
        List<ToolCallback> result = new ArrayList<>();
        for (ToolCallbackProvider provider : callbackProviders) {
            // ② 底层触发 MCP Client 向 http://localhost:18082/mcp 发送 tools/list（或读取握手后的工具列表）
            ToolCallback[] callbacks = provider.getToolCallbacks();
            if (callbacks != null) {
                result.addAll(Arrays.asList(callbacks));
            }
        }
        return result;
    }

    @Override
    public String invoke(String toolName, String argumentsJson) {
        // ③ 按工具名定位对应的远端 ToolCallback 代理对象
        ToolCallback callback = findCallback(toolName)
                .orElseThrow(() -> new IllegalArgumentException("MCP tool not found: " + toolName));
        // ④ 防御空参：部分无参工具或异常模型可能传 null/""，统一兜底为合法 JSON "{}" 防止 JSON-RPC 解析崩溃
        String safeArgs = (argumentsJson == null || argumentsJson.isBlank()) ? "{}" : argumentsJson;
        // ⑤ ★ 真正发起跨进程 HTTP POST http://localhost:18082/mcp (method: "tools/call")，并返回工具结果 JSON！
        return callback.call(safeArgs);
    }

    private Optional<ToolCallback> findCallback(String requestedName) {
        List<ToolCallback> tools = listAvailableTools();
        // ⑥ 策略 1：优先精确匹配
        for (ToolCallback cb : tools) {
            String defName = cb.getToolDefinition().name();
            if (defName.equals(requestedName)) {
                return Optional.of(cb);
            }
        }
        // ⑦ 策略 2：双向兼容命名空间前缀！
        //    情况 A：远端注册的是 "zhiguangTarget_query_redis_diagnostics"，但 Mock LLM / Prompt 传的是短名 "query_redis_diagnostics"
        //    情况 B：反过来远端是短名，但模型传了带前缀名
        //    注意：必须带下划线 "_" 边界，防止短名误匹配到毫不相干的工具后缀！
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

---

## 四、单条调用全链路沙盘推演（Dry Run）

以 `HybridAgentEngine` 在阶段一并行调用 `query_service_metrics` 为例，追踪一次跨进程 MCP 调用的完整数据流：

```text
[1] aegis-runtime (Port 18080)
    HybridAgentEngine.java:218
      -> invokeToolWithBackpressure("query_service_metrics", "{\"serviceName\":\"zhiguang-community\"}")
      -> ioSemaphore.tryAcquire(5s) 成功拿到 1 个并发许可
      -> McpToolInvoker.invoke("query_service_metrics", "{\"serviceName\":\"zhiguang-community\"}")
      -> findCallback() 匹配到 SyncMcpToolCallback(name="zhiguangTarget_query_service_metrics")
      -> callback.call("{\"serviceName\":\"zhiguang-community\"}")

[2] 跨进程 HTTP 网络传输 (Streamable HTTP POST -> Port 18082/mcp)
    Body: {"jsonrpc":"2.0","id":4,"method":"tools/call","params":{"name":"query_service_metrics","arguments":{"serviceName":"zhiguang-community"}}}

[3] aegis-mcp-target (Port 18082)
    McpServer 路由 -> MethodToolCallback 反射调用 ZhiguangDiagnosticsTools#queryServiceMetrics("zhiguang-community")
    -> 读取 TargetFaultRegistry.getActiveProfile() == "redis-hotspot"
    -> 序列化返回 JSON: {"serviceName":"zhiguang-community","releaseVersion":"v2.4.2","qps":3850,"redisCacheHitRatio":"61.3% (dropped from 98.5%)",...}

[4] 回包回到 aegis-runtime
    -> callback.call() 解包 JSON-RPC result.content[0].text，返回纯 JSON 字符串
    -> ioSemaphore.release() 归还并发许可
    -> WriteAheadStepExecutor 将该结果落盘 MySQL agent_step_log (status=SUCCEEDED)
```

---

## 五、小白看源码必卡 5 问（FAQ）

1. **Q：为什么 `aegis-mcp-target` 里的方法返回值全是 `String`（JSON 字符串），而不是直接返回 Java 对象 `MetricsDTO`？**  
   **A**：MCP 协议规范中，`tools/call` 回传给大模型的内容载体主要是 `TextContent`（纯文本）。虽然 Spring AI 也能自动帮你把 Java 对象序列化成 JSON，但显式返回 `toJson(map)` 让我们对发给大模型的字段名、精度、脱敏和字节大小拥有 **100% 掌控权**，也方便在测试和日志里直接打印核对。

2. **Q：`ZhiguangDiagnosticsTools` 的 7 个方法为什么既有中文注释，又把 `@Tool(description = ...)` 写成英文？**  
   **A**：英文描述在所有主流模型（DeepSeek / GPT / Claude / Qwen）的 Tokenizer 中占用的 **Token 数量通常比同等含义中文少 20%~35%**，而且主流模型在英文 Function Calling 指令遵循上的准确率普遍更稳！我们在 `SYSTEM_PROMPT` 和工具 Schema 用精炼英文省 Token、稳工具调用，在用户告警内容和最终输出报告支持自然中文，兼顾成本与体验。

3. **Q：我在 `aegis-runtime/pom.xml` 里看到它还依赖了 `aegis-mcp-target`（`<scope>test</scope>`），不是说跨进程解耦了吗？**  
   **A**：注意看 **`<scope>test</scope>`**！`aegis-runtime` 的正式生产代码（`src/main`）对 `aegis-mcp-target` **零代码依赖**！测试作用域引入它，仅仅是为了在 `mvn test` 自动化集成测试里，用几行代码在随机端口拉起一个真正的嵌入式 `McpTargetApplication` 服务端，实现“一键跑测试无需手工提前启 3 个进程”。

4. **Q：如果远端 MCP Server 突然新增了第 8 个工具 `restart_pod`，`aegis-runtime` 需要改代码才能发现它吗？会被大模型乱调吗？**  
   **A**：① **零代码修改即可自动发现**：`McpToolInvoker.listAvailableTools()` 会动态从 MCP 拉回全部 8 个工具交给大模型；② **绝对不会被乱调**：第 04A 课会详讲 `ToolRiskRegistry` 的 **Fail-Safe 铁律**——未在白名单登记的新工具 `restart_pod` 一律默认判为最高危 `L2_HIGH_WRITE`，大模型只要敢申请调它，立刻被 `PolicyGuard` 物理拦截挂起人工审批！

5. **Q：`McpToolInvoker.listAvailableTools()` 每次 `findCallback` 都调用了一遍 `listAvailableTools()`，会不会每次工具调用都发一次网络 `tools/list` 很慢？**  
   **A**：不会频繁发网络请求，Spring AI 的 `SyncMcpToolCallbackProvider` 在初始化/刷新时会在本地维护已发现的回调列表；但在更高 QPS 生产场景下（见下方短板），仍建议对 `name -> ToolCallback` 做一层带定期刷新的本地 Map 缓存，把查找复杂度从 $O(N)$ 降到 $O(1)$。

---

## 六、IDEA 逐行 Debug 作业 + 面试升华

### 动手 Debug 实操（约 5 分钟）
1. 在 `McpToolInvoker.java:30`（`listAvailableTools`）和 `McpToolInvoker.java:42`（`invoke`）以及 `ZhiguangDiagnosticsTools.java:36`（`queryServiceMetrics`）打下 3 个断点；
2. Debug 运行 `HybridAgentEngineIntegrationTest#shouldDiagnoseRedisHotspotEndToEnd()`；
3. 观察要点：
   - 停在 `McpToolInvoker.java:34` 时，展开 `callbacks` 数组，看清每个元素的 `getToolDefinition().name()`（注意它是否带了连接名前缀！）和 `inputSchema()`（验证 `@ToolParam` 确实被自动编译成了 JSON Schema）；
   - 停在 `ZhiguangDiagnosticsTools.java:36` 时，看 IDEA 调用栈（Call Stack）：你会看到请求是通过真实的 **Tomcat HTTP 线程**从 `/mcp` 端点打进来的，彻底证实是真跨进程 Streamable HTTP 协议调用！

### ⚠️ 当前短板
1. `McpToolInvoker.findCallback()` 每次调用工具都会遍历 `listAvailableTools()` 线性查找（$O(N)$），工具数涨到上百个时应加本地 `ConcurrentHashMap` 缓存与按需刷新机制；
2. 当前 MCP 端点 `/mcp` 尚未叠加生产级认证头（如 Bearer Token / mTLS 双向证书）。

### 📌 生产延伸
1. **MCP 工具安全认证与租户透传**：通过自定义 Spring AI MCP Client 的 HTTP Request Customizer，在每次 `/mcp` 请求头注入 `Authorization: Bearer <service-token>` 与 `X-Trace-Id` 实现全链路认证与分布式追踪串联；
2. **动态工具路由（Tool RAG）**：当企业内部 MCP 工具膨胀到 200+ 个时，全量塞进 LLM 的 `tools` 参数会吃掉上万 Prompt Token 且降低选工具准确率——生产上可按告警所属服务域先检索出 Top-15 相关工具再喂给模型。

### 💬 一句话面试话术
> **“我们采用 Spring AI 1.1 原生支持的 2025/2026 新版 Streamable HTTP MCP 协议将工具层与运行时彻底解耦：服务端用 `@Tool` 零侵入反射生成 JSON Schema 并收敛单一 `/mcp` 端点规避旧版双端点 SSE 的集群路由断裂；客户端通过 `ToolInvoker` 抽象适配命名空间前缀匹配，并把下游回滚幂等账本与 `query_action_status` 反查接口纳入契约，为上层 Durable 崩溃自愈打下基础。”**
