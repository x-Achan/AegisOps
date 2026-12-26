package com.aegisops.common.model;

import jakarta.validation.constraints.NotBlank;

/**
 * 人工审批请求体（Human-in-the-Loop）。
 */
public record ApprovalDecisionRequest(
        @NotBlank(message = "approver must not be blank")
        String approver,
        String comment
) {
}
