package com.aegisops.runtime.persistence;

import com.aegisops.common.enums.StepExecStatus;
import com.aegisops.common.enums.StepType;
import com.aegisops.common.model.StepTrace;

import java.time.Instant;

public record AgentStepLogEntity(
        Long id,
        String runId,
        int stepSeq,
        String subKey,
        long epoch,
        StepType stepType,
        String toolName,
        String idempotencyKey,
        StepExecStatus execStatus,
        String requestDigest,
        String resultRef,
        int promptTokens,
        int completionTokens,
        long latencyMs,
        String errorMessage,
        Instant createdAt,
        Instant updatedAt
) {
    public StepTrace toStepTrace() {
        String outputSummary = resultRef == null ? null : (resultRef.length() <= 240 ? resultRef : resultRef.substring(0, 240) + "...");
        return new StepTrace(
                stepSeq, subKey, stepType, toolName, idempotencyKey,
                requestDigest, outputSummary, execStatus,
                promptTokens, completionTokens, latencyMs, errorMessage
        );
    }
}
