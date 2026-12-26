package com.aegisops.common.model;

import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotBlank;

import java.time.Instant;

/**
 * 线上告警/故障排查请求契约。
 */
public record IncidentRequest(
        @NotBlank(message = "serviceName must not be blank")
        String serviceName,

        @NotBlank(message = "alertGroup must not be blank")
        String alertGroup,

        String severity,

        @NotBlank(message = "title must not be blank")
        String title,

        String description,

        Instant triggeredAt,

        @Min(1) @Max(20)
        Integer maxSteps,

        @Min(500) @Max(200000)
        Integer tokenBudget
) {
    public String fingerprint() {
        return serviceName + ":" + alertGroup;
    }

    public int effectiveMaxSteps() {
        return maxSteps != null ? maxSteps : 6;
    }

    public int effectiveTokenBudget() {
        return tokenBudget != null ? tokenBudget : 20000;
    }

    public Instant effectiveTriggeredAt() {
        return triggeredAt != null ? triggeredAt : Instant.now();
    }
}
