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
import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;
import org.springframework.web.client.RestClient;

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
    private final String targetControlUrl;

    public IncidentController(
            HybridAgentEngine engine,
            IncidentIngestService ingestService,
            TraceEventPipeline tracePipeline,
            ToolInvoker toolInvoker,
            ToolRiskRegistry riskRegistry,
            @Value("${aegis.mcp.target-control-url:http://localhost:18082}") String targetControlUrl
    ) {
        this.engine = engine;
        this.ingestService = ingestService;
        this.tracePipeline = tracePipeline;
        this.toolInvoker = toolInvoker;
        this.riskRegistry = riskRegistry;
        this.targetControlUrl = targetControlUrl;
    }

    /** 控制台演示辅助：同步切换靶场故障画像，避免浏览器点击不同场景时靶场状态错位 */
    @PostMapping("/demo/switch-target/{profile}")
    public Map<String, Object> switchTargetProfile(@PathVariable String profile) {
        try {
            RestClient.create(targetControlUrl)
                    .post()
                    .uri("/target/faults/{profile}", profile)
                    .retrieve()
                    .toBodilessEntity();
            return Map.of("switched", true, "profile", profile);
        } catch (Exception ex) {
            return Map.of("switched", false, "profile", profile, "reason", ex.getMessage());
        }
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
