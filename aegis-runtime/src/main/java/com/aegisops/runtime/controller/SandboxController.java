package com.aegisops.runtime.controller;

import com.aegisops.runtime.sandbox.SandboxExecutionResult;
import com.aegisops.runtime.sandbox.WarmSandboxPool;
import jakarta.validation.Valid;
import jakarta.validation.constraints.NotBlank;
import org.springframework.web.bind.annotation.*;

import java.util.Map;

/**
 * Docker 零信任沙箱诊断与规格观测接口。
 */
@RestController
@RequestMapping("/api/v1/sandbox")
public class SandboxController {

    public record SandboxAnalyzeRequest(
            @NotBlank String pythonScript,
            String logPayload,
            Long timeoutMs
    ) {
    }

    private final WarmSandboxPool sandboxPool;

    public SandboxController(WarmSandboxPool sandboxPool) {
        this.sandboxPool = sandboxPool;
    }

    @PostMapping("/analyze")
    public SandboxExecutionResult analyze(@Valid @RequestBody SandboxAnalyzeRequest request) {
        long timeout = (request.timeoutMs() != null && request.timeoutMs() > 0)
                ? Math.min(request.timeoutMs(), 15_000L)
                : 8_000L;
        return sandboxPool.executePythonAnalysis(request.pythonScript(), request.logPayload(), timeout);
    }

    @GetMapping("/spec")
    public Map<String, Object> specAndStats() {
        return Map.of(
                "spec", sandboxPool.getSpec(),
                "currentWarmPoolSize", sandboxPool.currentWarmPoolSize(),
                "warmHitCount", sandboxPool.getWarmHitCount(),
                "destroyedCount", sandboxPool.getDestroyedCount()
        );
    }
}
