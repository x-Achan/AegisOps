package com.aegisops.runtime.sse;

/**
 * 跨实例分布式 SSE 事件载荷（entryId 即 Redis Streams 分配的单调递增 StreamEntryID，直接映射 SSE id 字段）。
 */
public record SseEventMessage(
        String entryId,
        String runId,
        long epoch,
        String type,
        String payloadJson
) {
}
