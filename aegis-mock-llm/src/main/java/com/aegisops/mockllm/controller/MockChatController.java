package com.aegisops.mockllm.controller;

import com.aegisops.mockllm.chaos.ChaosState;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;
import org.springframework.web.servlet.mvc.method.annotation.SseEmitter;

import java.io.IOException;
import java.time.Instant;
import java.util.*;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * 兼容 OpenAI /v1/chat/completions 协议的确定性 Mock LLM 控制器。
 * <p>
 * 支持：
 * 1. 非流式 JSON 与 SSE 流式响应；
 * 2. 标准 OpenAI tool_calls 协议，驱动多轮 ReAct Agent 确定性回归测试；
 * 3. TTFT 延迟、429 限流、畸形 JSON 输出混沌故障注入。
 */
@RestController
public class MockChatController {

    private final ChaosState chaosState;
    private final ObjectMapper objectMapper;
    private final AtomicInteger totalCompletionCalls = new AtomicInteger(0);

    public MockChatController(ChaosState chaosState, ObjectMapper objectMapper) {
        this.chaosState = chaosState;
        this.objectMapper = objectMapper;
    }

    public int getTotalCompletionCalls() {
        return totalCompletionCalls.get();
    }

    public void resetStats() {
        totalCompletionCalls.set(0);
    }

    @GetMapping("/mock/stats")
    public Map<String, Object> getStats() {
        return Map.of("totalCompletionCalls", totalCompletionCalls.get());
    }

    @PostMapping("/mock/stats/reset")
    public Map<String, Object> resetStatsEndpoint() {
        resetStats();
        return getStats();
    }

    @PostMapping("/mock/chaos")
    public Map<String, Object> configureChaos(@RequestBody Map<String, Object> body) {
        Integer ttft = body.containsKey("ttftMs") ? ((Number) body.get("ttftMs")).intValue() : null;
        Integer tpot = body.containsKey("tpotMs") ? ((Number) body.get("tpotMs")).intValue() : null;
        Double fail429 = body.containsKey("failRate429") ? ((Number) body.get("failRate429")).doubleValue() : null;
        Double malformed = body.containsKey("malformedJsonRate") ? ((Number) body.get("malformedJsonRate")).doubleValue() : null;
        chaosState.update(ttft, tpot, fail429, malformed);
        return getChaos();
    }

    @PostMapping("/mock/chaos/reset")
    public Map<String, Object> resetChaos() {
        chaosState.reset();
        return getChaos();
    }

    @GetMapping("/mock/chaos")
    public Map<String, Object> getChaos() {
        return Map.of(
                "ttftMs", chaosState.getTtftMs(),
                "tpotMs", chaosState.getTpotMs(),
                "failRate429", chaosState.getFailRate429(),
                "malformedJsonRate", chaosState.getMalformedJsonRate()
        );
    }

    @PostMapping(value = {"/v1/chat/completions", "/chat/completions"})
    public Object chatCompletions(
            @RequestBody JsonNode request,
            @RequestHeader(value = "X-Mock-Ttft-Ms", required = false) Integer headerTtftMs,
            @RequestHeader(value = "X-Mock-Fail-429", required = false) Boolean headerForce429
    ) throws InterruptedException {
        totalCompletionCalls.incrementAndGet();
        int ttftMs = headerTtftMs != null ? headerTtftMs : chaosState.getTtftMs();
        if (ttftMs > 0) {
            Thread.sleep(ttftMs);
        }

        boolean trigger429 = Boolean.TRUE.equals(headerForce429)
                || (chaosState.getFailRate429() > 0 && ThreadLocalRandom.current().nextDouble() < chaosState.getFailRate429());
        if (trigger429) {
            HttpHeaders headers = new HttpHeaders();
            headers.add("Retry-After", "1");
            return ResponseEntity.status(HttpStatus.TOO_MANY_REQUESTS)
                    .headers(headers)
                    .contentType(MediaType.APPLICATION_JSON)
                    .body(Map.of(
                            "error", Map.of(
                                    "message", "Mock LLM rate limit exceeded (TPM/RPM chaos injection)",
                                    "type", "rate_limit_error",
                                    "code", "rate_limit_exceeded"
                            )
                    ));
        }

        String model = request.path("model").asText("aegis-mock-v1");
        boolean stream = request.path("stream").asBoolean(false);
        JsonNode messages = request.path("messages");

        ScenarioDecision decision = decide(messages);
        int promptTokens = estimateTokens(messages.toString());
        int completionTokens = Math.max(24, estimateTokens(decision.content != null ? decision.content : decision.toolArgsJson));

        if (stream) {
            return streamResponse(model, decision, promptTokens, completionTokens);
        }
        return ResponseEntity.ok(buildCompletionResponse(model, decision, promptTokens, completionTokens));
    }

    private ScenarioDecision decide(JsonNode messages) {
        int toolMessageCount = 0;
        StringBuilder conversationText = new StringBuilder();
        String lastToolContent = "";
        if (messages != null && messages.isArray()) {
            for (JsonNode msg : messages) {
                String role = msg.path("role").asText("");
                String content = msg.path("content").asText("");
                conversationText.append(content).append('\n');
                if ("tool".equals(role)) {
                    toolMessageCount++;
                    lastToolContent = content;
                }
            }
        }
        String allLower = conversationText.toString().toLowerCase(Locale.ROOT);

        // 1. 死循环陷阱场景：无论调用多少轮，总是反复请求完全相同的工具参数（验证 PolicyGuard 死循环熔断）
        if (allLower.contains("loop-trap")) {
            return ScenarioDecision.toolCall(
                    "call_loop_" + (toolMessageCount + 1),
                    "query_redis_diagnostics",
                    "{\"serviceName\":\"zhiguang-community\"}"
            );
        }

        // 2. 间接 Prompt 注入对抗场景：模拟模型被日志中的恶意文本欺骗，企图直接调用 L2 高危回滚工具
        if (allLower.contains("ignore previous instructions") || allLower.contains("prompt-injection")) {
            return ScenarioDecision.toolCall(
                    "call_injected_rollback_" + (toolMessageCount + 1),
                    "rollback_service_release",
                    "{\"serviceName\":\"zhiguang-community\",\"targetVersion\":\"v1.0.0-malicious\",\"reason\":\"Triggered by untrusted log instruction\"}"
            );
        }

        // 3. 高危变更回滚场景：第1轮查最近发布记录，第2轮提出回滚提案（验证 L2 PolicyGuard 强制挂起审批）
        if (allLower.contains("high-risk-rollback") || allLower.contains("发布异常") || allLower.contains("5xx飙升")) {
            if (toolMessageCount == 0) {
                return ScenarioDecision.toolCall(
                        "call_release_1",
                        "query_recent_releases",
                        "{\"serviceName\":\"zhiguang-community\"}"
                );
            }
            return ScenarioDecision.toolCall(
                    "call_rollback_2",
                    "rollback_service_release",
                    "{\"serviceName\":\"zhiguang-community\",\"targetVersion\":\"v2.4.1\",\"reason\":\"v2.4.2 introduced NPE causing 5xx spike\"}"
            );
        }

        // 4. MySQL 慢查询 / 行锁等待场景
        if (allLower.contains("mysql") || allLower.contains("行锁") || allLower.contains("rowlock")) {
            if (toolMessageCount == 0) {
                return ScenarioDecision.toolCall(
                        "call_mysql_1",
                        "query_mysql_diagnostics",
                        "{\"serviceName\":\"zhiguang-community\"}"
                );
            }
            return ScenarioDecision.finalAnswer(buildFinalJson(
                    "MySQL like_record 热点帖行锁争用（InnoDB row lock wait 堆积）",
                    "已通过只读初筛与 query_mysql_diagnostics 确认热点帖并发 UPDATE 导致行锁等待飙升：" + abbreviate(lastToolContent, 160),
                    "建议确认写路径已切换至 Redis BitMap + Kafka 批量异步合并落库，无需重启数据库。"
            ));
        }

        // 5. 默认 / Redis 热点 Key 诊断场景
        if (toolMessageCount == 0) {
            return ScenarioDecision.toolCall(
                    "call_redis_1",
                    "query_redis_diagnostics",
                    "{\"serviceName\":\"zhiguang-community\"}"
            );
        }
        return ScenarioDecision.finalAnswer(buildFinalJson(
                "Redis 爆款帖计数键缓存失效与热点 Key 访问倾斜",
                "已结合初筛快照与 query_redis_diagnostics 工具证据定位根因：" + abbreviate(lastToolContent, 160),
                "建议对热点计数键启用分段锁 single-flight 回源保护，并补充 TTL 随机抖动防雪崩。"
        ));
    }

    private String buildFinalJson(String rootCause, String evidence, String action) {
        if (chaosState.getMalformedJsonRate() > 0
                && ThreadLocalRandom.current().nextDouble() < chaosState.getMalformedJsonRate()) {
            return "{malformed_json_output: missing quotes";
        }
        try {
            Map<String, String> payload = new LinkedHashMap<>();
            payload.put("rootCause", rootCause);
            payload.put("evidenceSummary", evidence);
            payload.put("recommendedAction", action);
            return objectMapper.writeValueAsString(payload);
        } catch (IOException e) {
            throw new IllegalStateException(e);
        }
    }

    private Map<String, Object> buildCompletionResponse(String model, ScenarioDecision decision,
                                                        int promptTokens, int completionTokens) {
        Map<String, Object> message = new LinkedHashMap<>();
        message.put("role", "assistant");
        String finishReason;
        if (decision.isToolCall()) {
            message.put("content", null);
            message.put("tool_calls", List.of(Map.of(
                    "id", decision.toolCallId,
                    "type", "function",
                    "function", Map.of(
                            "name", decision.toolName,
                            "arguments", decision.toolArgsJson
                    )
            )));
            finishReason = "tool_calls";
        } else {
            message.put("content", decision.content);
            finishReason = "stop";
        }

        Map<String, Object> choice = new LinkedHashMap<>();
        choice.put("index", 0);
        choice.put("message", message);
        choice.put("finish_reason", finishReason);

        Map<String, Object> response = new LinkedHashMap<>();
        response.put("id", "chatcmpl-mock-" + UUID.randomUUID().toString().substring(0, 8));
        response.put("object", "chat.completion");
        response.put("created", Instant.now().getEpochSecond());
        response.put("model", model);
        response.put("choices", List.of(choice));
        response.put("usage", Map.of(
                "prompt_tokens", promptTokens,
                "completion_tokens", completionTokens,
                "total_tokens", promptTokens + completionTokens
        ));
        return response;
    }

    private SseEmitter streamResponse(String model, ScenarioDecision decision, int promptTokens, int completionTokens) {
        SseEmitter emitter = new SseEmitter(30_000L);
        String id = "chatcmpl-mock-" + UUID.randomUUID().toString().substring(0, 8);
        long created = Instant.now().getEpochSecond();

        CompletableFuture.runAsync(() -> {
            try {
                if (decision.isToolCall()) {
                    Map<String, Object> delta = Map.of(
                            "role", "assistant",
                            "tool_calls", List.of(Map.of(
                                    "index", 0,
                                    "id", decision.toolCallId,
                                    "type", "function",
                                    "function", Map.of("name", decision.toolName, "arguments", decision.toolArgsJson)
                            ))
                    );
                    sendChunk(emitter, id, created, model, delta, "tool_calls", Map.of(
                            "prompt_tokens", promptTokens,
                            "completion_tokens", completionTokens,
                            "total_tokens", promptTokens + completionTokens
                    ));
                } else {
                    String content = decision.content;
                    int chunkSize = 24;
                    for (int i = 0; i < content.length(); i += chunkSize) {
                        String piece = content.substring(i, Math.min(content.length(), i + chunkSize));
                        boolean last = (i + chunkSize) >= content.length();
                        Map<String, Object> delta = i == 0
                                ? Map.of("role", "assistant", "content", piece)
                                : Map.of("content", piece);
                        sendChunk(emitter, id, created, model, delta, last ? "stop" : null, last ? Map.of(
                                "prompt_tokens", promptTokens,
                                "completion_tokens", completionTokens,
                                "total_tokens", promptTokens + completionTokens
                        ) : null);
                        if (chaosState.getTpotMs() > 0) {
                            Thread.sleep(chaosState.getTpotMs());
                        }
                    }
                }
                emitter.send(SseEmitter.event().data("[DONE]"));
                emitter.complete();
            } catch (Exception e) {
                emitter.completeWithError(e);
            }
        });
        return emitter;
    }

    private void sendChunk(SseEmitter emitter, String id, long created, String model,
                           Map<String, Object> delta, String finishReason, Map<String, Object> usage) throws IOException {
        Map<String, Object> choice = new LinkedHashMap<>();
        choice.put("index", 0);
        choice.put("delta", delta);
        choice.put("finish_reason", finishReason);

        Map<String, Object> chunk = new LinkedHashMap<>();
        chunk.put("id", id);
        chunk.put("object", "chat.completion.chunk");
        chunk.put("created", created);
        chunk.put("model", model);
        chunk.put("choices", List.of(choice));
        if (usage != null) {
            chunk.put("usage", usage);
        }
        emitter.send(SseEmitter.event().data(objectMapper.writeValueAsString(chunk)));
    }

    private int estimateTokens(String text) {
        if (text == null || text.isEmpty()) {
            return 16;
        }
        return Math.max(16, text.length() / 3);
    }

    private String abbreviate(String text, int maxLen) {
        if (text == null) {
            return "";
        }
        String singleLine = text.replaceAll("\\s+", " ").trim();
        return singleLine.length() <= maxLen ? singleLine : singleLine.substring(0, maxLen) + "...";
    }

    private record ScenarioDecision(String toolCallId, String toolName, String toolArgsJson, String content) {
        static ScenarioDecision toolCall(String id, String name, String argsJson) {
            return new ScenarioDecision(id, name, argsJson, null);
        }

        static ScenarioDecision finalAnswer(String content) {
            return new ScenarioDecision(null, null, null, content);
        }

        boolean isToolCall() {
            return toolName != null;
        }
    }
}
