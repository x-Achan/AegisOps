package com.aegisops.common.util;

import com.aegisops.common.enums.RunStatus;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.*;

class IdempotencyKeyGeneratorTest {

    @Test
    void shouldProduceIdenticalKeyRegardlessOfJsonKeyOrder() {
        String k1 = IdempotencyKeyGenerator.generate(
                "run-001", 2, "call-1", "rollback_service_release",
                "{\"service\":\"zhiguang\",\"version\":\"v1.2.3\",\"nested\":{\"b\":2,\"a\":1}}"
        );
        String k2 = IdempotencyKeyGenerator.generate(
                "run-001", 2, "call-1", "rollback_service_release",
                "{\"nested\":{\"a\":1,\"b\":2},\"version\":\"v1.2.3\",\"service\":\"zhiguang\"}"
        );
        assertEquals(k1, k2);
        assertEquals(64, k1.length());
    }

    @Test
    void shouldDifferentiateSubKeyForParallelBranches() {
        String b1 = IdempotencyKeyGenerator.generate("run-001", 1, "mcp:metrics", "query_metrics", "{\"service\":\"zg\"}");
        String b2 = IdempotencyKeyGenerator.generate("run-001", 1, "mcp:logs", "query_metrics", "{\"service\":\"zg\"}");
        assertNotEquals(b1, b2);
    }

    @Test
    void shouldEnforceLegalStateTransitions() {
        assertTrue(RunStatus.CREATED.canTransitionTo(RunStatus.TRIAGING));
        assertTrue(RunStatus.INVESTIGATING.canTransitionTo(RunStatus.WAITING_APPROVAL));
        assertFalse(RunStatus.COMPLETED.canTransitionTo(RunStatus.INVESTIGATING));
        assertFalse(RunStatus.CREATED.canTransitionTo(RunStatus.VERIFYING));
    }
}
