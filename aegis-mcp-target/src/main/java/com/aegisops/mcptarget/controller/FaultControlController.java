package com.aegisops.mcptarget.controller;

import com.aegisops.mcptarget.state.TargetFaultRegistry;
import org.springframework.web.bind.annotation.*;

import java.util.Map;

/**
 * 靶场故障注入与状态观测控制器（用于集成测试与压测演示）。
 */
@RestController
@RequestMapping("/target")
public class FaultControlController {

    private final TargetFaultRegistry registry;

    public FaultControlController(TargetFaultRegistry registry) {
        this.registry = registry;
    }

    @PostMapping("/faults/{profile}")
    public Map<String, Object> switchFaultProfile(@PathVariable String profile) {
        registry.setActiveProfile(profile);
        return registry.summary();
    }

    @PostMapping("/reset")
    public Map<String, Object> reset() {
        registry.reset();
        return registry.summary();
    }

    @GetMapping("/state")
    public Map<String, Object> state() {
        return registry.summary();
    }
}
