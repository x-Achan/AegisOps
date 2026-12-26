package com.aegisops.common.model;

import com.aegisops.common.enums.ToolRiskLevel;

/**
 * 当 Agent 命中 L2_HIGH_WRITE 高危写动作时生成的挂起审批提案。
 */
public record PendingApproval(
        String approvalId,
        String toolName,
        String argumentsJson,
        String idempotencyKey,
        ToolRiskLevel riskLevel,
        String reason
) {
}
