package com.aegisops.runtime.persistence;

import com.aegisops.common.enums.ApprovalDecision;
import com.aegisops.common.enums.ToolRiskLevel;
import com.aegisops.common.model.PendingApproval;

import java.time.Instant;

public record AgentApprovalEntity(
        String approvalId,
        String runId,
        int stepSeq,
        String subKey,
        ToolRiskLevel riskLevel,
        String proposedTool,
        String proposedArgsJson,
        String idempotencyKey,
        String reason,
        ApprovalDecision decision,
        String approver,
        String comment,
        Instant expireAt,
        Instant decidedAt,
        Instant createdAt
) {
    public PendingApproval toPendingApproval() {
        return new PendingApproval(approvalId, proposedTool, proposedArgsJson, idempotencyKey, riskLevel, reason);
    }
}
