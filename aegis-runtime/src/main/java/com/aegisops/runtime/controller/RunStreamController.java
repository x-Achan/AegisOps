package com.aegisops.runtime.controller;

import com.aegisops.runtime.sse.RedisStreamSseBroker;
import com.aegisops.runtime.sse.SseEventMessage;
import jakarta.servlet.http.HttpServletResponse;
import org.springframework.http.MediaType;
import org.springframework.web.bind.annotation.*;
import org.springframework.web.servlet.mvc.method.annotation.SseEmitter;

import java.util.List;

/**
 * 跨实例分布式 SSE 流式订阅与断线续传网关接口。
 */
@RestController
@RequestMapping("/api/v1/runs")
public class RunStreamController {

    private final RedisStreamSseBroker sseBroker;

    public RunStreamController(RedisStreamSseBroker sseBroker) {
        this.sseBroker = sseBroker;
    }

    @GetMapping(value = "/{runId}/stream", produces = MediaType.TEXT_EVENT_STREAM_VALUE)
    public SseEmitter streamRun(
            @PathVariable String runId,
            @RequestHeader(value = "Last-Event-ID", required = false) String headerLastEventId,
            @RequestParam(value = "lastEventId", required = false) String queryLastEventId,
            HttpServletResponse response
    ) {
        // 禁止 Nginx / 代理层缓冲 SSE 分片，避免流式输出堆积
        response.setHeader("X-Accel-Buffering", "no");
        response.setHeader("Cache-Control", "no-cache");
        String resumeFrom = (headerLastEventId != null && !headerLastEventId.isBlank())
                ? headerLastEventId
                : queryLastEventId;
        return sseBroker.subscribe(runId, resumeFrom);
    }

    @GetMapping("/{runId}/events")
    public List<SseEventMessage> replayEvents(
            @PathVariable String runId,
            @RequestParam(value = "after", required = false) String afterEntryId
    ) {
        return sseBroker.readEventsAfter(runId, afterEntryId);
    }
}
