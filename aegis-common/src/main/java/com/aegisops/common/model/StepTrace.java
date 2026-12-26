package com.aegisops.common.model;

import com.aegisops.common.enums.StepExecStatus;
import com.aegisops.common.enums.StepType;

/**
 * 单步执行轨迹记录（对应持久化表 agent_step_log 的内存视图）。
 */
public record StepTrace(
        int stepSeq,
        String subKey,
        StepType stepType,
        String toolName,
        String idempotencyKey,
        String argumentsJson,
        String outputSummary,
        StepExecStatus execStatus,
        int promptTokens,
        int completionTokens,
        long latencyMs,
        String errorMessage
) {
}
