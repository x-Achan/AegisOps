package com.aegisops.runtime.sse;

/**
 * SSE 实时事件发布接口（解耦引擎与底层 Redis Streams 传输）。
 */
public interface SseEventPublisher {

    String publish(String runId, long epoch, String eventType, String payloadJson);
}
