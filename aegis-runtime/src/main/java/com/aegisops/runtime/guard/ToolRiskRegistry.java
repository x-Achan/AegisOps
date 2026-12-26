package com.aegisops.runtime.guard;

import com.aegisops.common.enums.ToolRiskLevel;
import org.springframework.stereotype.Component;

import java.util.Collections;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * 工具风险分级注册表（Fail-Safe 原则：未显式登记的未知工具默认按 L2_HIGH_WRITE 处理）。
 */
@Component
public class ToolRiskRegistry {

    private final Map<String, ToolRiskLevel> riskLevels = new ConcurrentHashMap<>();

    public ToolRiskRegistry() {
        // Observability & Infra-Diag 只读工具组
        riskLevels.put("query_service_metrics", ToolRiskLevel.L0_READ);
        riskLevels.put("query_recent_error_logs", ToolRiskLevel.L0_READ);
        riskLevels.put("query_redis_diagnostics", ToolRiskLevel.L0_READ);
        riskLevels.put("query_mysql_diagnostics", ToolRiskLevel.L0_READ);
        riskLevels.put("query_recent_releases", ToolRiskLevel.L0_READ);
        riskLevels.put("query_action_status", ToolRiskLevel.L0_READ);

        // Action 高危写操作工具组：必须挂起人工审批
        riskLevels.put("rollback_service_release", ToolRiskLevel.L2_HIGH_WRITE);
    }

    public ToolRiskLevel resolveRiskLevel(String rawToolName) {
        String normalized = normalizeName(rawToolName);
        if (riskLevels.containsKey(normalized)) {
            return riskLevels.get(normalized);
        }
        // 支持 MCP 客户端带前缀的工具名匹配（如 zhiguangTarget_rollback_service_release）
        for (Map.Entry<String, ToolRiskLevel> entry : riskLevels.entrySet()) {
            if (normalized.endsWith("_" + entry.getKey()) || normalized.endsWith("." + entry.getKey())) {
                return entry.getValue();
            }
        }
        // Fail-safe：未知工具默认最高风险等级，禁止模型越权调用
        return ToolRiskLevel.L2_HIGH_WRITE;
    }

    public Map<String, ToolRiskLevel> snapshot() {
        return Collections.unmodifiableMap(riskLevels);
    }

    private String normalizeName(String rawToolName) {
        return rawToolName == null ? "" : rawToolName.trim();
    }
}
