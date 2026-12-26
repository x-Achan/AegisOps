package com.aegisops.runtime.persistence;

import java.time.Instant;

public record AgentCheckpointEntity(
        Long id,
        String runId,
        int stepSeq,
        long epoch,
        String nodeName,
        String stateJson,
        Instant createdAt
) {
}
