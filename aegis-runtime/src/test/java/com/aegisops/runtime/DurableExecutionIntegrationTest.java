package com.aegisops.runtime;

import com.aegisops.common.enums.ApprovalDecision;
import com.aegisops.common.enums.RunStatus;
import com.aegisops.common.model.DiagnosisReport;
import com.aegisops.common.model.IncidentRequest;
import com.aegisops.mcptarget.McpTargetApplication;
import com.aegisops.mcptarget.state.TargetFaultRegistry;
import com.aegisops.mockllm.MockLlmApplication;
import com.aegisops.mockllm.chaos.ChaosState;
import com.aegisops.mockllm.controller.MockChatController;
import com.aegisops.runtime.durable.*;
import com.aegisops.runtime.engine.HybridAgentEngine;
import com.aegisops.runtime.persistence.*;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.web.servlet.context.ServletWebServerApplicationContext;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;

import java.time.Instant;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Phase 2 Durable Execution 深度验证集成测试：
 * 1. 中途崩溃（kill -9）断点续传，严格验证零重复 LLM 扣费（Mock LLM 调用数精确等于 2）；
 * 2. Fencing Token (epoch) 防脑裂校验，验证 GC 暂停旧 Worker 写入被原子拒绝；
 * 3. Human-in-the-Loop 审批唤醒闭环（WAITING_APPROVAL -> RESUMING -> EXECUTING_ACTION -> VERIFYING -> COMPLETED）；
 * 4. R1 崩溃窗口验证：下游回滚成功但本地未落盘 SUCCEEDED 时崩溃，Reconciler 恢复后反查下游状态，严格零双回滚；
 * 5. 人工驳回 + 审批超时自动取消（DurableReconciler 扫表自愈）。
 */
@SpringBootTest(classes = AegisRuntimeApplication.class, webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@ActiveProfiles("test")
class DurableExecutionIntegrationTest {

    private static ConfigurableApplicationContext mockLlmCtx;
    private static ConfigurableApplicationContext mcpTargetCtx;
    private static int mockLlmPort;
    private static int mcpTargetPort;

    @Autowired
    private HybridAgentEngine engine;

    @Autowired
    private AgentRunRepository runRepo;

    @Autowired
    private AgentCheckpointRepository checkpointRepo;

    @Autowired
    private AgentApprovalRepository approvalRepo;

    @Autowired
    private LeaseManager leaseManager;

    @Autowired
    private HumanApprovalService approvalService;

    @Autowired
    private DurableReconciler reconciler;

    @Autowired
    private CrashFaultInjector crashFaultInjector;

    @BeforeAll
    static void startExternalServers() {
        SpringApplication mockApp = new SpringApplication(MockLlmApplication.class);
        mockApp.setDefaultProperties(Map.of(
                "server.port", "0",
                "server.shutdown", "immediate",
                "spring.autoconfigure.exclude",
                "org.springframework.boot.autoconfigure.jdbc.DataSourceAutoConfiguration,"
                        + "org.springframework.boot.autoconfigure.data.redis.RedisAutoConfiguration,"
                        + "org.springframework.boot.autoconfigure.kafka.KafkaAutoConfiguration",
                "spring.ai.openai.api-key", "unused-in-mock-server",
                "spring.ai.mcp.client.enabled", "false",
                "spring.ai.mcp.server.enabled", "false"
        ));
        mockLlmCtx = mockApp.run("--spring.config.name=mock-llm-durable-test");
        mockLlmPort = ((ServletWebServerApplicationContext) mockLlmCtx).getWebServer().getPort();

        SpringApplication mcpApp = new SpringApplication(McpTargetApplication.class);
        mcpApp.setDefaultProperties(Map.ofEntries(
                Map.entry("server.port", "0"),
                Map.entry("server.shutdown", "immediate"),
                Map.entry("spring.autoconfigure.exclude",
                        "org.springframework.boot.autoconfigure.jdbc.DataSourceAutoConfiguration,"
                                + "org.springframework.boot.autoconfigure.data.redis.RedisAutoConfiguration,"
                                + "org.springframework.boot.autoconfigure.kafka.KafkaAutoConfiguration"),
                Map.entry("spring.ai.openai.api-key", "unused-in-mcp-server"),
                Map.entry("spring.ai.mcp.client.enabled", "false"),
                Map.entry("spring.ai.mcp.server.enabled", "true"),
                Map.entry("spring.ai.mcp.server.name", "zhiguang-target-mcp"),
                Map.entry("spring.ai.mcp.server.version", "1.0.0"),
                Map.entry("spring.ai.mcp.server.protocol", "STREAMABLE"),
                Map.entry("spring.ai.mcp.server.type", "SYNC"),
                Map.entry("spring.ai.mcp.server.streamable-http.mcp-endpoint", "/mcp")
        ));
        mcpTargetCtx = mcpApp.run("--spring.config.name=mcp-target-durable-test");
        mcpTargetPort = ((ServletWebServerApplicationContext) mcpTargetCtx).getWebServer().getPort();
    }

    @AfterAll
    static void stopExternalServers() {
        if (mcpTargetCtx != null) {
            mcpTargetCtx.close();
        }
        if (mockLlmCtx != null) {
            mockLlmCtx.close();
        }
    }

    @DynamicPropertySource
    static void registerDynamicProperties(DynamicPropertyRegistry registry) {
        registry.add("spring.ai.mcp.server.enabled", () -> "false");
        registry.add("spring.ai.openai.base-url", () -> "http://localhost:" + mockLlmPort);
        registry.add("spring.ai.openai.api-key", () -> "test-mock-key");
        registry.add("spring.ai.mcp.client.streamable-http.connections.zhiguangTarget.url",
                () -> "http://localhost:" + mcpTargetPort);
        registry.add("spring.ai.mcp.client.streamable-http.connections.zhiguangTarget.endpoint", () -> "/mcp");
    }

    @BeforeEach
    void resetAll() {
        crashFaultInjector.clearAll();
        mcpTargetCtx.getBean(TargetFaultRegistry.class).reset();
        mockLlmCtx.getBean(MockChatController.class).resetStats();
        mockLlmCtx.getBean(ChaosState.class).reset();
    }

    @Test
    void shouldRecoverFromMidFlightCrashWithoutDuplicateLlmCalls() {
        MockChatController mockLlm = mockLlmCtx.getBean(MockChatController.class);
        TargetFaultRegistry targetRegistry = mcpTargetCtx.getBean(TargetFaultRegistry.class);
        targetRegistry.setActiveProfile("redis-hotspot");

        IncidentRequest req = new IncidentRequest(
                "zhiguang-community", "redis-crash-replay", "P1",
                "Redis 热点崩溃恢复演练", "模拟 Turn 0 完成后 Worker kill -9",
                Instant.now(), 6, 20000
        );
        String runId = engine.createRun(req);

        // 武装崩溃点：Turn 0 LLM + query_redis_diagnostics 落盘后立刻抛出模拟 kill -9 崩溃
        crashFaultInjector.armOnce("AFTER_TURN0_TOOL");
        assertThrows(CrashFaultInjector.SimulatedWorkerCrashException.class, () -> engine.resume(runId));

        AgentRunEntity crashedRun = runRepo.findById(runId).orElseThrow();
        assertEquals(RunStatus.INVESTIGATING, crashedRun.status());
        assertEquals(2L, crashedRun.epoch());
        assertEquals(1, mockLlm.getTotalCompletionCalls(), "Turn 0 LLM should have been called exactly once before crash");

        // 模拟租约过期，由 DurableReconciler 扫描接管并断点恢复
        runRepo.forceExpireLease(runId, Instant.now().minusSeconds(5));
        DurableReconciler.SweepStats stats = reconciler.sweepOnce();
        assertEquals(1, stats.recoveredExpiredLeases());

        AgentRunEntity recoveredRun = runRepo.findById(runId).orElseThrow();
        assertEquals(RunStatus.COMPLETED, recoveredRun.status());
        assertEquals(3L, recoveredRun.epoch(), "Recovery must increment Fencing Token epoch from 2 -> 3");

        // 核心 Durable 断言：恢复时 Turn 0 命中持久化 Replay，整个任务总共只调用了 2 次 LLM（Turn 0 + Turn 1），零重复扣费！
        assertEquals(2, mockLlm.getTotalCompletionCalls(),
                "Replay must skip already SUCCEEDED Turn 0 LLM call (expected strictly 2 total calls)");
    }

    @Test
    void shouldRejectStaleWorkerWriteWithFencingToken() {
        IncidentRequest req = new IncidentRequest(
                "zhiguang-community", "fencing-test", "P1",
                "Fencing Token 脑裂防写测试", "模拟 Worker A Full GC 后被 Worker B 抢占",
                Instant.now(), 6, 20000
        );
        String runId = engine.createRun(req);

        // Worker A 抢占成功 -> epoch 1 -> 2
        long epochA;
        try (LeaseManager.LeaseHandle leaseA = leaseManager.tryClaimAs(runId, 1L, "worker-A").orElseThrow()) {
            epochA = leaseA.epoch();
            assertEquals(2L, epochA);

            // 修复 P0-1 回归验证：租约未过期前，Worker B 绝对不能抢走健康运行中的 Worker A 的任务！
            assertTrue(leaseManager.tryClaimAs(runId, 2L, "worker-B").isEmpty(),
                    "Healthy unexpired lease MUST NOT be stolen by another worker");

            // 模拟 Worker A 发生 Full GC 停顿导致租约真正过期 -> Worker B 抢占接管 -> epoch 2 -> 3
            runRepo.forceExpireLease(runId, Instant.now().minusSeconds(2));
            try (LeaseManager.LeaseHandle leaseB = leaseManager.tryClaimAs(runId, 2L, "worker-B").orElseThrow()) {
                assertEquals(3L, leaseB.epoch());

                // Worker A 苏醒后尝试用旧 epoch=2 写状态转移与 Checkpoint -> 必须全部被原子拒绝！
                assertThrows(StaleEpochException.class, () -> runRepo.transitionStatusFenced(
                        runId, epochA, RunStatus.CREATED, RunStatus.TRIAGING,
                        "TRIAGING", 1, 0, null, null, null, false
                ));
                assertThrows(StaleEpochException.class, () -> checkpointRepo.saveCheckpointFenced(
                        runId, 1, epochA, "TRIAGING", "{\"stale\":true}"
                ));

                // Worker B 使用新 epoch=3 写入正常成功
                assertDoesNotThrow(() -> runRepo.transitionStatusFenced(
                        runId, leaseB.epoch(), RunStatus.CREATED, RunStatus.TRIAGING,
                        "TRIAGING", 1, 0, null, null, null, false
                ));
            }
        }

        AgentRunEntity finalRun = runRepo.findById(runId).orElseThrow();
        assertEquals(RunStatus.TRIAGING, finalRun.status());
        assertEquals(3L, finalRun.epoch());
    }

    @Test
    void shouldCompleteHumanApprovalWakeUpAndIdempotentRollbackEndToEnd() {
        TargetFaultRegistry targetRegistry = mcpTargetCtx.getBean(TargetFaultRegistry.class);
        targetRegistry.setActiveProfile("release-5xx");

        IncidentRequest req = new IncidentRequest(
                "zhiguang-community", "high-risk-rollback", "P0",
                "v2.4.2 发布异常导致 5xx飙升", "触发人工审批闭环",
                Instant.now(), 6, 20000
        );

        DiagnosisReport paused = engine.diagnose(req);
        assertEquals(RunStatus.WAITING_APPROVAL, paused.status());
        assertNotNull(paused.pendingApproval());
        assertEquals(0, targetRegistry.getRollbackExecutionCount());

        // SRE 审批通过 -> 自动唤醒执行回滚 + VERIFYING 二次巡检 -> COMPLETED
        DiagnosisReport completed = approvalService.approveAndResume(
                paused.pendingApproval().approvalId(), "sre-alice", "Confirmed NPE in v2.4.2, approved rollback"
        );

        assertEquals(RunStatus.COMPLETED, completed.status());
        assertEquals("REMEDIATED_AND_VERIFIED", completed.terminationReason());
        assertEquals(1, targetRegistry.getRollbackExecutionCount());
        assertEquals("v2.4.1", targetRegistry.getCurrentReleaseVersion());
        assertEquals(ApprovalDecision.APPROVED,
                approvalRepo.findById(paused.pendingApproval().approvalId()).orElseThrow().decision());
    }

    @Test
    void shouldPreventDoubleRollbackInWriteAheadCrashWindow() {
        TargetFaultRegistry targetRegistry = mcpTargetCtx.getBean(TargetFaultRegistry.class);
        targetRegistry.setActiveProfile("release-5xx");

        IncidentRequest req = new IncidentRequest(
                "zhiguang-community", "high-risk-rollback", "P0",
                "v2.4.2 发布异常 5xx飙升 (R1 崩溃窗口演练)", "验证下游回滚成功后本地落盘前崩溃零双回滚",
                Instant.now(), 6, 20000
        );

        DiagnosisReport paused = engine.diagnose(req);
        String runId = paused.runId();
        String approvalId = paused.pendingApproval().approvalId();

        // 仅在事务内标记 APPROVED + RESUMING（顺便验证 Outbox/Reconciler 唤醒路径！）
        approvalService.markApprovedInTx(approvalId, "sre-bob", "Approved for R1 crash test");

        // 武装 R1 崩溃窗口：下游 rollback_service_release 执行成功返回后、本地标记 SUCCEEDED 之前强杀进程！
        crashFaultInjector.armOnce("WRITE_AHEAD_AFTER_MCP_BEFORE_COMMIT");
        assertThrows(CrashFaultInjector.SimulatedWorkerCrashException.class, () -> engine.resume(runId));

        // 此时下游实际已经回滚了 1 次，但本地 agent_run 仍处于 EXECUTING_ACTION、step_log 仍为 DISPATCHING
        assertEquals(1, targetRegistry.getRollbackExecutionCount());
        assertEquals(RunStatus.EXECUTING_ACTION, runRepo.findById(runId).orElseThrow().status());

        // 模拟租约过期 -> Reconciler 接管恢复 -> 发现 DISPATCHING -> 反查下游 query_action_status 确认已回滚 -> 直接收口！
        runRepo.forceExpireLease(runId, Instant.now().minusSeconds(5));
        DurableReconciler.SweepStats stats = reconciler.sweepOnce();
        assertEquals(1, stats.recoveredExpiredLeases());

        AgentRunEntity finalRun = runRepo.findById(runId).orElseThrow();
        assertEquals(RunStatus.COMPLETED, finalRun.status());
        assertEquals("REMEDIATED_AND_VERIFIED", finalRun.terminationReason());
        // 最关键的 R1 断言：尽管经历了最凶险的崩溃窗口并重跑，真实回滚次数严格为 1（零双回滚）！
        assertEquals(1, targetRegistry.getRollbackExecutionCount(),
                "Crash window recovery MUST NOT execute rollback twice!");
    }

    @Test
    void shouldCancelRunOnHumanRejectionAndApprovalTimeout() {
        TargetFaultRegistry targetRegistry = mcpTargetCtx.getBean(TargetFaultRegistry.class);
        targetRegistry.setActiveProfile("release-5xx");

        // Case 1: 人工驳回 -> CANCELLED
        DiagnosisReport paused1 = engine.diagnose(new IncidentRequest(
                "zhiguang-community", "high-risk-rollback", "P0",
                "v2.4.2 发布异常 5xx飙升 - 驳回演练", "test reject",
                Instant.now(), 6, 20000
        ));
        DiagnosisReport rejected = approvalService.reject(
                paused1.pendingApproval().approvalId(), "sre-charlie", "False alarm, do not rollback"
        );
        assertEquals(RunStatus.CANCELLED, rejected.status());
        assertEquals(ApprovalDecision.REJECTED,
                approvalRepo.findById(paused1.pendingApproval().approvalId()).orElseThrow().decision());

        // Case 2: 审批超时 -> Reconciler 自动置 EXPIRED + CANCELLED
        DiagnosisReport paused2 = engine.diagnose(new IncidentRequest(
                "zhiguang-community", "high-risk-rollback", "P0",
                "v2.4.2 发布异常 5xx飙升 - 超时演练", "test timeout",
                Instant.now(), 6, 20000
        ));
        String aprId2 = paused2.pendingApproval().approvalId();
        approvalRepo.forceExpireApproval(aprId2, Instant.now().minusSeconds(10));

        DurableReconciler.SweepStats stats = reconciler.sweepOnce();
        assertEquals(1, stats.expiredApprovals());
        assertEquals(ApprovalDecision.EXPIRED, approvalRepo.findById(aprId2).orElseThrow().decision());
        assertEquals(RunStatus.CANCELLED, runRepo.findById(paused2.runId()).orElseThrow().status());
        assertEquals(0, targetRegistry.getRollbackExecutionCount());
    }

    @Test
    void shouldParkAndRecoverOnUpstream429RateLimitInsteadOfFailingRun() {
        TargetFaultRegistry targetRegistry = mcpTargetCtx.getBean(TargetFaultRegistry.class);
        targetRegistry.setActiveProfile("redis-hotspot");

        // 注入 100% 上游 429 限流故障
        mockLlmCtx.getBean(ChaosState.class).update(0, 0, 1.0, 0.0);

        IncidentRequest req = new IncidentRequest(
                "zhiguang-community", "redis-429-retry", "P1",
                "上游 LLM 429 限流延迟重试验证", "验证限流不判死 FAILED 而是泊车等待重试",
                Instant.now(), 6, 20000
        );
        DiagnosisReport parked = engine.diagnose(req);

        // 修复 P0-2 断言：遇到 429 绝不能直接判死 FAILED，必须保持 INVESTIGATING 并写入 next_trigger_at！
        assertEquals(RunStatus.INVESTIGATING, parked.status());
        assertEquals("RETRY_SCHEDULED:UPSTREAM_LLM_429", parked.terminationReason());
        AgentRunEntity dbRun = runRepo.findById(parked.runId()).orElseThrow();
        assertNull(dbRun.leaseOwner(), "Lease must be released while parked for retry");
        assertNotNull(dbRun.nextTriggerAt(), "next_trigger_at must be persisted for reconciler/delay recovery");

        // 恢复上游服务健康 + 模拟退避时间到期 -> Reconciler 自动拉起并顺利 COMPLETED！
        mockLlmCtx.getBean(ChaosState.class).reset();
        runRepo.parkForDelayedRetryFenced(parked.runId(), dbRun.epoch(), Instant.now().minusSeconds(1), "DUE_FOR_RETRY");

        DurableReconciler.SweepStats stats = reconciler.sweepOnce();
        assertEquals(1, stats.recoveredDueDelayedRuns());
        assertEquals(RunStatus.COMPLETED, runRepo.findById(parked.runId()).orElseThrow().status());
    }
}
