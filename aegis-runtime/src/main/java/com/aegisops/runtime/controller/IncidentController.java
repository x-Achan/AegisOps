package com.aegisops.runtime.controller;

import com.aegisops.common.model.DiagnosisReport;
import com.aegisops.common.model.IncidentRequest;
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
    private final ToolInvoker toolInvoker;
    private final ToolRiskRegistry riskRegistry;

    public IncidentController(HybridAgentEngine engine, ToolInvoker toolInvoker, ToolRiskRegistry riskRegistry) {
        this.engine = engine;
        this.toolInvoker = toolInvoker;
        this.riskRegistry = riskRegistry;
    }

    @PostMapping("/diagnose")
    public DiagnosisReport diagnose(@Valid @RequestBody IncidentRequest request) {
        return engine.diagnose(request);
    }

    @GetMapping("/{runId}")
    public ResponseEntity<DiagnosisReport> getRun(@PathVariable String runId) {
        return engine.findRun(runId)
                .map(ResponseEntity::ok)
                .orElseGet(() -> ResponseEntity.notFound().build());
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
