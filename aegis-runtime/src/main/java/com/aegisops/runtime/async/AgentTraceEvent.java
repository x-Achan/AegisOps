package com.aegisops.runtime.async;

import java.time.Instant;

/**
 * 异步可观测与计费 Trace 事件（通过 Kafka agent.trace.events 解耦主链路落库）。
 */
public record AgentTraceEvent(
        String runId,
        String serviceName,
        String eventType,
        String status,
        int promptTokens,
        int completionTokens,
        long durationMs,
        String terminationReason,
        Instant recordedAt
) {
}
