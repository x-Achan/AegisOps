package com.aegisops.common.model;

import com.aegisops.common.enums.RunStatus;

import java.util.List;

/**
 * 端到端故障诊断输出报告。
 */
public record DiagnosisReport(
        String runId,
        String fingerprint,
        RunStatus status,
        String rootCause,
        String evidenceSummary,
        String recommendedAction,
        PendingApproval pendingApproval,
        List<StepTrace> steps,
        int totalPromptTokens,
        int totalCompletionTokens,
        long durationMs,
        String terminationReason
) {
    public int totalTokens() {
        return totalPromptTokens + totalCompletionTokens;
    }
}
