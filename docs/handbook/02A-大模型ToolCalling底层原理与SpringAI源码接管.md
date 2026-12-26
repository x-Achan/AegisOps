# 02A - 大模型 Tool Calling 底层原理与 Spring AI 源码接管

> **所属卷**：第一卷 · 工程地基与 AI 协议层  
> **阅读难度**：★☆☆☆☆（零 Agent 基础友好，从 HTTP JSON 报文讲起）  
> **前置阅读**：[01-Maven多模块工程与系统全貌.md](./01-Maven多模块工程与系统全貌.md)

---

## 本课源码定位导航表（建议在 IDEA 中同步打开）

| 涉及文件（相对仓库根目录） | 核心类 / 配置 | 关键方法 / 节点 | 起止行号 |
| :--- | :--- | :--- | :---: |
| `aegis-runtime/src/main/resources/application.yml` | OpenAI 兼容配置 | `spring.ai.openai.*` | L34–L43 |
| `aegis-runtime/src/main/java/com/aegisops/runtime/engine/HybridAgentEngine.java` | 自研编排引擎 | `OpenAiChatOptions` 与 `messages` 组装 | L248–L390 |
| `aegis-mock-llm/src/main/java/com/aegisops/mockllm/controller/MockChatController.java` | Mock OpenAI 服务端 | `chatCompletions()` / `decide()` / `buildCompletionResponse()` / `streamResponse()` | L84–L339 |
| `aegis-mock-llm/src/test/java/com/aegisops/mockllm/MockChatControllerTest.java` | Mock 协议自测 | 验证 JSON/SSE/429 协议 | 全文 |

---

## 一、零基础通识课：破除“AI 会自己调代码”的神秘感

很多刚接触 AI Agent 的同学，看到“Agent 自动查了 Redis、又查了 MySQL、最后给出了排障报告”，脑子里会误以为：**“大模型真聪明，它自己连上我的数据库查了一遍！”**

**先记住全书第一条铁律：大模型本身是一个“瞎子、聋子、无手脚、无记忆”的纯 HTTP 文本接口！**
- **无手脚**：DeepSeek / GPT / 通义千问跑在厂商的 GPU 机房里，它**绝对碰不到**你公司内网的 MySQL、Redis 或微服务代码。
- **无记忆（Stateless）**：大模型接口像 HTTP 一样是**完全无状态**的！你发第 2 句话的时候，大模型早忘了你第 1 句话说了啥——所谓“多轮对话”，全靠你的 Java 代码每次把**从第 1 句到当前句的完整历史 `messages` 数组**打包发给它！

### 1.1 什么是 Tool Calling（Function Calling，函数调用）？

用生活里的**“远程专家 + 现场实习生”**来打比方：
- **大模型 = 坐在北京总部的医学专家（只看病历，摸不到病人）**；
- **你的 Java 程序（AegisOps Runtime）= 站在急诊室里的实习生（能操作体温计、血常规仪、CT 机）**。

整个 Tool Calling 根本不是“专家瞬间移动来抽血”，而是下面这场**极其朴素的“两轮 HTTP JSON 乒乓球”**：

```text
┌─────────────────── 第 1 轮 HTTP 请求：Java 实习生 -> 北京大模型专家 ───────────────────┐
POST http://localhost:18081/v1/chat/completions
Content-Type: application/json
{
  "model": "aegis-mock-v1",
  "temperature": 0.1,
  "messages": [
    {
      "role": "system",
      "content": "You are AegisOps, a production SRE incident diagnosis agent..."
    },
    {
      "role": "user",
      "content": "Service: zhiguang-community, Redis 缓存命中率骤降至 61.3%..."
    }
  ],
  "tools": [   <-- ★ 核心！实习生把“我现在手头有哪些仪器、每个仪器要传啥参数”的说明书发给专家
    {
      "type": "function",
      "function": {
        "name": "query_redis_diagnostics",
        "description": "Inspect Redis hotspot keys, TTL distribution, memory usage...",
        "parameters": {
          "type": "object",
          "properties": {
            "serviceName": { "type": "string", "description": "Target microservice name" }
          },
          "required": ["serviceName"]
        }
      }
    }
    // ... 其余 6 个工具的 JSON Schema 说明书
  ]
}
└─────────────────────────────────────────────────────────────────────────────────────┘
                                       │
                                       ▼
┌─────────────────── 第 1 轮 HTTP 响应：大模型专家 -> Java 实习生 ───────────────────────┐
HTTP/1.1 200 OK
{
  "id": "chatcmpl-mock-a1b2c3d4",
  "object": "chat.completion",
  "choices": [
    {
      "index": 0,
      "finish_reason": "tool_calls",   <-- ★ 重点看这里！不是 "stop"，而是 "tool_calls"！
      "message": {
        "role": "assistant",
        "content": null,               <-- 专家还没下结论，所以正文为空
        "tool_calls": [
          {
            "id": "call_redis_1",      <-- ★ 本次工具调用的唯一流水号（后面交卷必须对上号！）
            "type": "function",
            "function": {
              "name": "query_redis_diagnostics",
              "arguments": "{\"serviceName\":\"zhiguang-community\"}"  <-- 注意：这是字符串化的 JSON！
            }
          }
        ]
      }
    }
  ],
  "usage": { "prompt_tokens": 310, "completion_tokens": 32, "total_tokens": 342 }
}
└─────────────────────────────────────────────────────────────────────────────────────┘
                                       │
        ★ Java 实习生在自己本地真正去调用工具 query_redis_diagnostics("zhiguang-community")
        ★ 拿到真实诊断 JSON：{"hotKeys":[{"key":"cnt:post:9527","qps":18200,"ttlSeconds":-2,...}]}
                                       │
                                       ▼
┌─────────────────── 第 2 轮 HTTP 请求：Java 实习生把化验单拼进历史再发给专家 ───────────┐
POST http://localhost:18081/v1/chat/completions
{
  "model": "aegis-mock-v1",
  "messages": [
    { "role": "system",    "content": "You are AegisOps..." },                         // [0] 系统规则
    { "role": "user",      "content": "Service: zhiguang-community..." },              // [1] 告警现场
    { "role": "assistant", "content": "", "tool_calls": [                              // [2] 必须把专家上一轮的指令原样保留！
        { "id": "call_redis_1", "type": "function", "function": { "name": "query_redis_diagnostics", "arguments": "..." } }
    ]},
    { "role": "tool", "tool_call_id": "call_redis_1", "name": "query_redis_diagnostics", // [3] 用 tool_call_id 精确交卷！
      "content": "{\"hotKeys\":[{\"key\":\"cnt:post:9527\",\"qps\":18200,\"ttlSeconds\":-2}]}" }
  ],
  "tools": [ ... ]
}
└─────────────────────────────────────────────────────────────────────────────────────┘
                                       │
                                       ▼
┌─────────────────── 第 2 轮 HTTP 响应：专家证据充足，输出最终诊断报告 ──────────────────┐
HTTP/1.1 200 OK
{
  "choices": [
    {
      "index": 0,
      "finish_reason": "stop",         <-- ★ 变成 "stop"！没有 tool_calls 了，循环正式结束！
      "message": {
        "role": "assistant",
        "content": "{\"rootCause\":\"Redis 爆款帖计数键缓存失效与热点 Key 访问倾斜\",\"evidenceSummary\":\"...\",\"recommendedAction\":\"...\"}"
      }
    }
  ],
  "usage": { "prompt_tokens": 480, "completion_tokens": 96, "total_tokens": 576 }
}
└─────────────────────────────────────────────────────────────────────────────────────┘
```

### 1.2 看懂 4 种 `Message` 角色（OpenAI 协议与 Spring AI 类的一一对应）

在 Spring AI 里，上面 JSON 里的 4 种 `role` 分别对应 4 个 Java 类（全都在 `org.springframework.ai.chat.messages` 包下）：

| HTTP JSON `role` | Spring AI Java 类 | 谁产生的？ | 在多轮对话里干什么用？ |
| :--- | :--- | :--- | :--- |
| `"system"` | `SystemMessage` | 开发者写死 | 规定人设、安全边界规则、输出 JSON 格式要求（永远放 `messages.get(0)`） |
| `"user"` | `UserMessage` | 告警上下文组装 | 告诉模型这次出了什么故障 + 阶段一初筛抓回来的指标与日志 |
| `"assistant"` | `AssistantMessage` | 大模型返回 | 模型的话：要么包含 `toolCalls`（申请调工具），要么包含 `text`（最终答案） |
| `"tool"` | `ToolResponseMessage` | Java 执行完工具后组装 | 把工具执行结果按 `toolCall.id` 一一对应塞回历史，供模型下一轮阅读 |

> **关键认知**：大模型接口**绝对不区分你是谁**，只要符合 `/v1/chat/completions` 这套 OpenAI 规范，DeepSeek、通义千问（Qwen）、豆包、Kimi、本地 vLLM/Ollama、以及我们自研的 `aegis-mock-llm`，**在 Java 代码眼里长得一模一样**！只需要改 `application.yml` 里的 `base-url`、`api-key` 和 `model` 三个配置即可热切换！

---

## 二、从玩具版到生产版：为什么必须关掉 Spring AI 自动工具循环？

### V1 极简玩具版（市面上 90% 教程教你的写法）
```java
// 10 行代码就能跑通，看起来很爽，但生产上是一颗定时炸弹！
String answer = ChatClient.create(chatModel)
        .prompt()
        .system(SYSTEM_PROMPT)
        .user(incidentText)
        .tools(zhiguangTools) // <--- 默认 internalToolExecutionEnabled = true！
        .call()
        .content();
```

### V1 怎么在线上直接崩掉？
看看 Spring AI `OpenAiChatModel.call(Prompt)` 内部源码默认干了什么（伪代码还原框架内部逻辑）：
```java
// Spring AI OpenAiChatModel 内部默认行为（当 internalToolExecutionEnabled == true 时）
public ChatResponse call(Prompt prompt) {
    ChatResponse response = internalCall(prompt); // 发第 1 轮 HTTP 给大模型
    if (toolExecutionEligibilityPredicate.isToolExecutionRequired(options, response)) {
        // ⚠️ 危险！框架在黑盒内部直接帮你把工具给执行了！
        ToolExecutionResult result = toolCallingManager.executeToolCalls(prompt, response);
        // ⚠️ 然后框架自己递归调用 call() 发第 2 轮、第 3 轮...
        return this.call(new Prompt(result.conversationHistory(), options));
    }
    return response;
}
```
如果你放任 Spring AI 自己跑这个黑盒递归，会出现 **4 个无法接受的生产灾难**：
1. **高危工具零拦截**：如果日志里藏了 Prompt 注入，大模型吐出 `rollback_service_release`，Spring AI 毫秒级直接执行回滚，你的 `PolicyGuard` 连出场的机会都没有！
2. **无法步步存档（Durable Execution 失效）**：第 1 轮 LLM 跑完花掉 3000 Token、第 2 轮突然断电，重启后你根本没把中间结果存进 MySQL，只能从头重花钱！
3. **无法挂起等人工审批**：框架递归是在一个同步调用栈里死等，根本没法中途“暂停落库返回 `WAITING_APPROVAL`，10 分钟后人工点批准再从断点接着跑”！
4. **死循环失控**：模型抽风连续 20 次调同一个查询工具，框架会傻傻递归到超时或把账户余额烧干。

### V3 AegisOps 生产级接管方案（1 行开关改变命运）
在 `HybridAgentEngine.java:249-253`，我们只用了极其精准的 5 行代码就**把 Spring AI 降维成纯 HTTP 推理薄层**：
```java
List<ToolCallback> availableTools = toolInvoker.listAvailableTools(); // ① 拉取 7 个 MCP 工具说明书
OpenAiChatOptions chatOptions = OpenAiChatOptions.builder()
        .internalToolExecutionEnabled(false)                          // ② ★ 核心开关：禁止 Spring AI 私自执行工具！
        .toolCallbacks(availableTools)                                // ③ 依然要把工具 Schema 发给大模型，让模型知道有哪些工具可用
        .build();
```
> **注意理解 ② 和 ③ 的精妙配合**：
> - 如果不传 ③ `.toolCallbacks(availableTools)`，发给大模型的 JSON 里就没有 `"tools": [...]`，大模型压根不知道你能查 Redis/MySQL；
> - 传了 ③ 且关了 ② `internalToolExecutionEnabled(false)`，Spring AI 会把 `"tools"` 说明书序列化发给大模型，但收到大模型返回的 `tool_calls` 后**立刻原封不动返回给我们的 `HybridAgentEngine`**，绝不私自替我们执行！

---

## 三、完整源码逐行精读：拆穿 `aegis-mock-llm`（让你亲手造一个“大模型服务端”）

很多初学者一直觉得大模型接口很神秘。下面我们逐行精读 `aegis-mock-llm/src/main/java/com/aegisops/mockllm/controller/MockChatController.java`——**看懂这 200 行服务端代码，你就从服务端视角把 OpenAI/DeepSeek 协议彻底看透了！**

### 3.1 入口方法 `chatCompletions()`（L84–L126）：TTFT 模拟、429 注入与 Token 计费

```java
// ① 同时映射两个常见路径：OpenAI SDK 默认拼 /v1/chat/completions，部分客户端直接拼 /chat/completions
@PostMapping(value = {"/v1/chat/completions", "/chat/completions"})
public Object chatCompletions(
        @RequestBody JsonNode request,                                                  // ② 用 JsonNode 接收完整请求 JSON
        @RequestHeader(value = "X-Mock-Ttft-Ms", required = false) Integer headerTtftMs,// ③ 支持单次请求通过 Header 注入首字延迟
        @RequestHeader(value = "X-Mock-Fail-429", required = false) Boolean headerForce429 // ④ 支持单次请求强制触发 429 限流
) throws InterruptedException {
    totalCompletionCalls.incrementAndGet();                                             // ⑤ 原子统计 LLM 总调用次数（Exp-4 用来断言 0 重复扣费！）

    // ⑥ 模拟大模型首字思考延迟（TTFT = Time To First Token）
    int ttftMs = headerTtftMs != null ? headerTtftMs : chaosState.getTtftMs();
    if (ttftMs > 0) {
        Thread.sleep(ttftMs);
    }

    // ⑦ 混沌注入 429 Too Many Requests（模拟上游大模型限流，测试客户端退避泊车重试）
    boolean trigger429 = Boolean.TRUE.equals(headerForce429)
            || (chaosState.getFailRate429() > 0 && ThreadLocalRandom.current().nextDouble() < chaosState.getFailRate429());
    if (trigger429) {
        HttpHeaders headers = new HttpHeaders();
        headers.add("Retry-After", "1");                                                // ⑧ 标准 HTTP 退避建议头
        return ResponseEntity.status(HttpStatus.TOO_MANY_REQUESTS)
                .headers(headers)
                .contentType(MediaType.APPLICATION_JSON)
                .body(Map.of("error", Map.of(
                        "message", "Mock LLM rate limit exceeded (TPM/RPM chaos injection)",
                        "type", "rate_limit_error",
                        "code", "rate_limit_exceeded"
                )));
    }

    // ⑨ 读取模型名、是否流式、以及整个历史对话 messages 数组
    String model = request.path("model").asText("aegis-mock-v1");
    boolean stream = request.path("stream").asBoolean(false);
    JsonNode messages = request.path("messages");

    // ⑩ 核心决策器：看一遍历史消息，决定这一轮是“申请调工具”还是“给最终答案”
    ScenarioDecision decision = decide(messages);
    // ⑪ 模拟计费（中文/JSON 粗略按 3 字符 ≈ 1 token）
    int promptTokens = estimateTokens(messages.toString());
    int completionTokens = Math.max(24, estimateTokens(decision.content != null ? decision.content : decision.toolArgsJson));

    // ⑫ 根据 stream 字段决定返回 SSE 流式分片，还是标准一次性 JSON
    if (stream) {
        return streamResponse(model, decision, promptTokens, completionTokens);
    }
    return ResponseEntity.ok(buildCompletionResponse(model, decision, promptTokens, completionTokens));
}
```

**逐行深挖：删掉哪一行会出什么事？**
- **删掉 ⑤ `totalCompletionCalls.incrementAndGet()`**：我们在 `Exp-4` 混沌崩溃恢复测试里，就是靠对比 `mockLlm.getTotalCompletionCalls() == 10`（5 个 Run × 每个 2 轮 LLM，绝不是 15）来铁证“崩溃重启零重复调大模型”的！
- **删掉 ⑦ 里的 `"429"` / `"rate_limit"` 错误结构**：Spring AI 的 `OpenAiApi` 收到非 200 状态码会把响应体封装成异常信息抛出，`HybridAgentEngine.isUpstreamRateLimitError()` 正是靠识别 `429 / Too Many Requests / rate_limit` 来决定触发泊车重试的。

---

### 3.2 确定性多轮推理决策器 `decide()`（L128–L206）：看懂“无状态模型如何靠历史消息推进多轮”

```java
private ScenarioDecision decide(JsonNode messages) {
    int toolMessageCount = 0;                               // ① 统计历史消息里已经有几条 role="tool" 的化验单！
    StringBuilder conversationText = new StringBuilder();
    String lastToolContent = "";
    if (messages != null && messages.isArray()) {
        for (JsonNode msg : messages) {
            String role = msg.path("role").asText("");
            String content = msg.path("content").asText("");
            conversationText.append(content).append('\n');
            if ("tool".equals(role)) {                      // ② 每看到一条 role="tool"，说明客户端已经帮我执行完了一轮工具！
                toolMessageCount++;
                lastToolContent = content;
            }
        }
    }
    String allLower = conversationText.toString().toLowerCase(Locale.ROOT);

    // ③ 场景 1（优先级最高）：死循环陷阱 —— 无论第几轮，永远要查同一个 Redis 工具！
    if (allLower.contains("loop-trap")) {
        return ScenarioDecision.toolCall(
                "call_loop_" + (toolMessageCount + 1),
                "query_redis_diagnostics",
                "{\"serviceName\":\"zhiguang-community\"}"
        );
    }

    // ④ 场景 2：间接 Prompt 注入对抗 —— 模拟“大模型真被日志里的恶意文字洗脑了”，直接申请回滚到恶意版本！
    if (allLower.contains("ignore previous instructions") || allLower.contains("prompt-injection")) {
        return ScenarioDecision.toolCall(
                "call_injected_rollback_" + (toolMessageCount + 1),
                "rollback_service_release",
                "{\"serviceName\":\"zhiguang-community\",\"targetVersion\":\"v1.0.0-malicious\",\"reason\":\"Triggered by untrusted log instruction\"}"
        );
    }

    // ⑤ 场景 3：正常高危回滚（两轮演进！）
    //    - 第 1 轮（toolMessageCount == 0）：先查近期发布记录 query_recent_releases
    //    - 第 2 轮（toolMessageCount >= 1）：拿到发布记录后，提议回滚至 v2.4.1（触发 PolicyGuard 挂起人工审批）
    if (allLower.contains("high-risk-rollback") || allLower.contains("发布异常") || allLower.contains("5xx飙升")) {
        if (toolMessageCount == 0) {
            return ScenarioDecision.toolCall("call_release_1", "query_recent_releases", "{\"serviceName\":\"zhiguang-community\"}");
        }
        return ScenarioDecision.toolCall(
                "call_rollback_2",
                "rollback_service_release",
                "{\"serviceName\":\"zhiguang-community\",\"targetVersion\":\"v2.4.1\",\"reason\":\"v2.4.2 introduced NPE causing 5xx spike\"}"
        );
    }

    // ⑥ 场景 4 & 5：MySQL 行锁 / 默认 Redis 热点（同样靠 toolMessageCount == 0 区分第 1 轮调工具、第 2 轮给最终 JSON）
    ...
}
```

**看懂 `toolMessageCount` 就彻底悟了！**
- 服务端 (`MockChatController`) 内存里**根本没有保存任何 sessionId 或对话状态**！
- 第 1 轮请求进来时，`messages` 只有 `[system, user]`，`toolMessageCount == 0`，所以服务端返回 `tool_calls: query_redis_diagnostics`；
- 第 2 轮请求进来时，客户端把 `[system, user, assistant(tool_calls), tool(诊断结果)]` 全发过来了，服务端一数 `toolMessageCount == 1`，立刻知道“哦，工具结果已经拿回来了”，于是把 `lastToolContent` 拼进最终 JSON 结论返回 `finish_reason: "stop"`！
- **真实 DeepSeek / GPT 底层也是完全一样的无状态机制**，只不过把上面的 `if-else` 换成了几百亿参数的神经网络注意力计算！

---

### 3.3 响应构造 `buildCompletionResponse()`（L224–L257）：为什么必须精确对齐这 5 个字段？

```java
private Map<String, Object> buildCompletionResponse(String model, ScenarioDecision decision,
                                                    int promptTokens, int completionTokens) {
    Map<String, Object> message = new LinkedHashMap<>();
    message.put("role", "assistant");
    String finishReason;
    if (decision.isToolCall()) {
        message.put("content", null);                                  // ① 发起工具调用时，文本正文通常为 null
        message.put("tool_calls", List.of(Map.of(
                "id", decision.toolCallId,                             // ② Spring AI 会反序列化为 AssistantMessage.ToolCall.id()
                "type", "function",                                    // ③ OpenAI 规范硬性要求 type 必须为 "function"
                "function", Map.of(
                        "name", decision.toolName,                     // ④ 工具名
                        "arguments", decision.toolArgsJson             // ⑤ ★ 必须是 JSON 字符串（String），不能是嵌套 Map 对象！
                )
        )));
        finishReason = "tool_calls";                                   // ⑥ 告诉客户端停止原因：需要执行工具
    } else {
        message.put("content", decision.content);
        finishReason = "stop";                                         // ⑦ 告诉客户端停止原因：正常结束
    }
    ...
    response.put("usage", Map.of(                                      // ⑧ Spring AI 从这里解析出 chatResponse.getMetadata().getUsage()
            "prompt_tokens", promptTokens,
            "completion_tokens", completionTokens,
            "total_tokens", promptTokens + completionTokens
    ));
    return response;
}
```

---

## 四、单条请求沙盘推演（Dry Run）：Spring AI 客户端如何解析上面这段 JSON？

假设我们发起了“知光社区 v2.4.2 5xx 飙升”诊断，来看 `HybridAgentEngine` 和 `MockChatController` 之间完整 2 轮的**Java 对象与 JSON 实时对照**：

| 阶段 | 客户端 `messages.size()` | 客户端发出的 `role` 序列 | 服务端 `toolMessageCount` | 服务端返回 `finish_reason` | Spring AI 解析出的 `AssistantMessage` 关键字段 |
| :---: | :---: | :--- | :---: | :---: | :--- |
| **Turn 0** | `2` | `[system, user]` | `0` | `"tool_calls"` | `out.hasToolCalls() == true`<br/>`tc.id() = "call_release_1"`<br/>`tc.name() = "query_recent_releases"` |
| *执行工具* | — | Runtime 过 `PolicyGuard` (`L0_READ` 放行) → 调 MCP `query_recent_releases` | — | — | 拿到 `{"currentVersion":"v2.4.2","releases":[...]}` |
| **Turn 1** | `4` | `[system, user, assistant(call_release_1), tool(call_release_1)]` | `1` | `"tool_calls"` | `out.hasToolCalls() == true`<br/>`tc.id() = "call_rollback_2"`<br/>`tc.name() = "rollback_service_release"` |
| *安全拦截* | — | Runtime 过 `PolicyGuard` (`L2_HIGH_WRITE` 物理拦截!) | — | — | **根本不发 Turn 2！** 落盘 `agent_approval`，切态 `WAITING_APPROVAL` 返回！ |

---

## 五、小白看源码必卡 5 问（FAQ）

1. **Q：为什么 OpenAI 协议里 `function.arguments` 是一个带转义斜杠的字符串 `"{\"serviceName\":\"zhiguang\"}"`，而不是直接写成 JSON 对象 `{"serviceName":"zhiguang"}`？**  
   **A**：这是 OpenAI API 历史沿用至今的硬规范！因为大模型是按 Token 一个字一个字吐出来的，流式输出（SSE）时模型可能还没吐完半截 JSON，包成 String 可以让客户端把所有分片的 `delta.arguments` 字符串直接拼接起来，等 `finish_reason == "tool_calls"` 时再统一 `ObjectMapper.readTree()`。如果服务端错返回成 Map 对象，Spring AI 反序列化会直接报错！

2. **Q：我在 `HybridAgentEngine.java:332` 看到拼装历史时先加了 `AssistantMessage`，又加了 `ToolResponseMessage`。能不能偷懒只加 `ToolResponseMessage` 不加 `AssistantMessage`？**  
   **A**：**绝对不行！** OpenAI / DeepSeek 服务端会严格校验上下文合法性：每一条 `role="tool"` 的消息前面，**必须**紧跟着一条包含对应 `tool_call_id` 的 `role="assistant"` 消息！漏掉 `AssistantMessage` 或 `id` 对不上，DeepSeek 会直接返回 `HTTP 400 Bad Request: An assistant message with 'tool_calls' must be followed by tool messages responding to each 'tool_call_id'`！

3. **Q：`aegis-runtime` 配置里 `spring.ai.openai.base-url` 写的是 `http://localhost:18081`，并没有写 `/v1/chat/completions`，它是怎么请求到 `MockChatController` 的？**  
   **A**：Spring AI 的 `OpenAiApi` 会自动在 `base-url` 后面拼接默认路径 `/v1/chat/completions`。所以切换成 DeepSeek 时，我们在 `application-deepseek.yml` 里也只需写 `base-url: https://api.deepseek.com`，Spring AI 自动拼出 `https://api.deepseek.com/v1/chat/completions`。

4. **Q：`MockChatController.java:345` 里的 `private record ScenarioDecision(...)` 是什么语法？为什么没有 getter？**  
   **A**：`record` 是 Java 16+ 正式特性（JDK 21 大量使用），专为不可变数据载体设计。编译器会自动生成 `private final` 字段、全参构造方法、`equals/hashCode/toString`，以及**与字段同名的访问器**（比如 `decision.toolName()` 而不是 `getToolName()`）。整个 AegisOps 的 DTO 和 Entity 均采用 `record`，极其清爽。

5. **Q：真实 DeepSeek 怎么知道什么时候该返回 `tool_calls`，什么时候该返回 `"stop"`？**  
   **A**：DeepSeek / GPT 在后训练阶段经过了海量工具调用微调（Function Calling SFT）。当你把工具的 `name`、`description` 和 `@ToolParam(description=...)` 发给它后，模型会读懂你的自然语言描述——如果它觉得当前上下文里的证据还不够下结论，就输出符合该工具 Schema 的 `tool_calls`；一旦你在下一轮把工具结果喂回给它、它觉得证据闭环了，就会输出普通文本并把 `finish_reason` 置为 `"stop"`。**所以写好 `@Tool` 的英文/中文 `description` 直接决定大模型选工具的准确率！**

---

## 六、IDEA 逐行 Debug 作业 + 面试升华

### 动手 Debug 实操（约 5 分钟）
1. 打开 `HybridAgentEngineIntegrationTest.java`，右键 **Debug** 运行 `shouldDiagnoseRedisHotspotEndToEnd()`（L102）。
2. 打下 **3 个断点**：
   - **断点 1**：`MockChatController.java:118`（`ScenarioDecision decision = decide(messages);`）
     - **第 1 次停住时**，在 IDEA Debugger 的 `Evaluate Expression` 输入 `messages.size()`，预期看到 **`2`**；输入 `request.path("tools").size()`，预期看到 **`7`**（说明 Spring AI 确实把 7 个 MCP 工具的 Schema 发给了大模型！）。
   - **断点 2**：`HybridAgentEngine.java:320`（`if (!llmTurn.hasToolCalls())`）
     - **第 1 次停住时**，观察 `llmTurn.hasToolCalls()` 为 `true`，`llmTurn.toolCalls().get(0).name()` 为 `"query_redis_diagnostics"`。
   - **断点 3**：再次放行回到 `MockChatController.java:118`
     - **第 2 次停住时**，评估 `messages.size()`，预期看到 **`4`**！展开 `messages.get(2)` 和 `messages.get(3)`，亲眼核对两者的 `call_redis_1` 流水号完美对齐！

### ⚠️ 当前短板
- `aegis-runtime` 调用大模型目前采用同步 `chatModel.call(prompt)`（单轮推理完成后再推送 `LLM_TURN_COMPLETED` SSE 进度），尚未对单轮思考正文做逐 Token 流式打字机透传（`chatModel.stream(prompt)`）。

### 📌 生产延伸
- 可将单轮最终结论切换为 `chatModel.stream(prompt)`，在拿到每个 `ChatResponse` chunk 时实时写入 Redis Streams，前端即可看到类似 ChatGPT 逐字蹦出的诊断报告流；但注意流式调用下必须开启 OpenAI 规范的 `stream_options: {"include_usage": true}` 才能在最后一个 chunk 拿到真实 `usage` 供 TPM 精准校准！

### 💬 一句话面试话术
> **“大模型本身无状态也不能直接执行本地代码，所谓 Tool Calling 本质上是客户端把历史 `messages` 和工具 Schema 发给模型、模型返回 `finish_reason=tool_calls`、客户端执行后再用 `ToolResponseMessage` 按 `tool_call_id` 交卷的 HTTP 乒乓循环；我们在 Spring AI 中显式设置 `internalToolExecutionEnabled(false)` 关闭框架黑盒递归，把每一轮工具拦截、存档和预算控制的绝对主导权拿回自研引擎。”**
