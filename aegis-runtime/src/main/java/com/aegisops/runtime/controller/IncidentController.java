package com.aegisops.runtime.controller;

import com.aegisops.common.model.DiagnosisReport;
import com.aegisops.common.model.IncidentRequest;
import com.aegisops.runtime.async.AgentTraceEvent;
import com.aegisops.runtime.async.IncidentIngestService;
import com.aegisops.runtime.async.TraceEventPipeline;
import com.aegisops.runtime.engine.HybridAgentEngine;
import com.aegisops.runtime.guard.ToolRiskRegistry;
import com.aegisops.runtime.tool.ToolInvoker;
import jakarta.validation.Valid;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.util.List;
import java.util.Map;

@RestController
@RequestMapping("/api/v1/incidents")
public class IncidentController {

    private final HybridAgentEngine engine;
    private final IncidentIngestService ingestService;
    private final TraceEventPipeline tracePipeline;
    private final ToolInvoker toolInvoker;
    private final ToolRiskRegistry riskRegistry;

    public IncidentController(
            HybridAgentEngine engine,
            IncidentIngestService ingestService,
            TraceEventPipeline tracePipeline,
            ToolInvoker toolInvoker,
            ToolRiskRegistry riskRegistry
    ) {
        this.engine = engine;
        this.ingestService = ingestService;
        this.tracePipeline = tracePipeline;
        this.toolInvoker = toolInvoker;
        this.riskRegistry = riskRegistry;
    }

    /** 同步诊断入口（适合快速演示与单测） */
    @PostMapping("/diagnose")
    public DiagnosisReport diagnose(@Valid @RequestBody IncidentRequest request) {
        return engine.diagnose(request);
    }

    /** 生产级异步告警接入入口（Redis 两阶段风暴聚合 -> MySQL 落盘 -> Kafka 异步派发 -> 返回 SSE 订阅地址） */
    @PostMapping("/ingest")
    public ResponseEntity<IncidentIngestService.IngestResult> ingestAsync(@Valid @RequestBody IncidentRequest request) {
        return ResponseEntity.accepted().body(ingestService.ingestAsync(request));
    }

    @GetMapping("/{runId}")
    public ResponseEntity<DiagnosisReport> getRun(@PathVariable String runId) {
        return engine.findRun(runId)
                .map(ResponseEntity::ok)
                .orElseGet(() -> ResponseEntity.notFound().build());
    }

    @GetMapping("/traces")
    public List<AgentTraceEvent> listTraces() {
        return tracePipeline.snapshotTraces();
    }

    @GetMapping("/tools")
    public List<Map<String, Object>> listDiscoveredTools() {
        return toolInvoker.listAvailableTools().stream()
                .map(cb -> Map.<String, Object>of(
                        "name", cb.getToolDefinition().name(),
                        "description", cb.getToolDefinition().description(),
                        "riskLevel", riskRegistry.resolveRiskLevel(cb.getToolDefinition().name()).name()
                ))
                .toList();
    }
}
