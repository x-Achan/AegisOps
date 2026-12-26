package com.aegisops.runtime.persistence;

import com.aegisops.common.enums.RunStatus;

import java.time.Instant;

public record AgentRunEntity(
        String runId,
        String incidentFingerprint,
        String serviceName,
        String alertTitle,
        String requestJson,
        RunStatus status,
        String currentNode,
        long epoch,
        String leaseOwner,
        Instant leaseExpireAt,
        Instant nextTriggerAt,
        int tokenBudget,
        int tokensUsed,
        int maxSteps,
        int currentStep,
        String workflowVersion,
        String terminationReason,
        String resultJson,
        Instant createdAt,
        Instant updatedAt
) {
}
