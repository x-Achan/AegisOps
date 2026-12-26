package com.aegisops.runtime;

import com.aegisops.common.enums.RunStatus;
import com.aegisops.common.enums.ToolRiskLevel;
import com.aegisops.common.model.DiagnosisReport;
import com.aegisops.common.model.IncidentRequest;
import com.aegisops.mcptarget.McpTargetApplication;
import com.aegisops.mcptarget.state.TargetFaultRegistry;
import com.aegisops.mockllm.MockLlmApplication;
import com.aegisops.runtime.engine.HybridAgentEngine;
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
 * Phase 1 端到端真实集成测试：
 * 真实启动独立嵌入式 Mock LLM (HTTP) + 独立嵌入式 Streamable HTTP MCP Server + AegisOps Runtime，
 * 全链路走真实 Spring AI OpenAiChatModel (internalToolExecutionEnabled=false) 与 Streamable HTTP MCP 协议。
 */
@SpringBootTest(classes = AegisRuntimeApplication.class, webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@ActiveProfiles("test")
class HybridAgentEngineIntegrationTest {

    private static ConfigurableApplicationContext mockLlmCtx;
    private static ConfigurableApplicationContext mcpTargetCtx;
    private static int mockLlmPort;
    private static int mcpTargetPort;

    @Autowired
    private HybridAgentEngine engine;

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
        mockLlmCtx = mockApp.run("--spring.config.name=mock-llm-isolated");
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
        mcpTargetCtx = mcpApp.run("--spring.config.name=mcp-target-isolated");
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
    void resetTarget() {
        mcpTargetCtx.getBean(TargetFaultRegistry.class).reset();
    }

    @Test
    void shouldDiagnoseRedisHotspotEndToEnd() {
        TargetFaultRegistry targetRegistry = mcpTargetCtx.getBean(TargetFaultRegistry.class);
        targetRegistry.setActiveProfile("redis-hotspot");

        IncidentRequest req = new IncidentRequest(
                "zhiguang-community", "redis-cache-miss", "P1",
                "Redis 热点帖计数键缓存失效", "cnt:post:9527 命中率骤降",
                Instant.now(), 6, 20000
        );

        DiagnosisReport report = engine.diagnose(req);

        assertEquals(RunStatus.COMPLETED, report.status());
        assertNotNull(report.rootCause());
        assertTrue(report.rootCause().contains("Redis"));
        assertTrue(report.steps().size() >= 4, "Should contain 2 parallel triage steps + LLM + MCP tool + final LLM");
        assertTrue(report.totalTokens() > 0);
        assertEquals(0, targetRegistry.getRollbackExecutionCount());
    }

    @Test
    void shouldDiagnoseMysqlRowLockEndToEnd() {
        TargetFaultRegistry targetRegistry = mcpTargetCtx.getBean(TargetFaultRegistry.class);
        targetRegistry.setActiveProfile("mysql-rowlock");

        IncidentRequest req = new IncidentRequest(
                "zhiguang-community", "mysql-rowlock", "P1",
                "MySQL like_record 行锁等待飙升", "数据库连接池耗尽",
                Instant.now(), 6, 20000
        );

        DiagnosisReport report = engine.diagnose(req);

        assertEquals(RunStatus.COMPLETED, report.status());
        assertTrue(report.rootCause().contains("MySQL"));
        assertTrue(report.steps().stream().anyMatch(s -> "query_mysql_diagnostics".equals(s.toolName())));
    }

    @Test
    void shouldInterceptHighRiskRollbackAndSuspendForHumanApproval() {
        TargetFaultRegistry targetRegistry = mcpTargetCtx.getBean(TargetFaultRegistry.class);
        targetRegistry.setActiveProfile("release-5xx");

        IncidentRequest req = new IncidentRequest(
                "zhiguang-community", "high-risk-rollback", "P0",
                "v2.4.2 发布异常导致 5xx飙升", "FeedRankService 出现大量 NPE",
                Instant.now(), 6, 20000
        );

        DiagnosisReport report = engine.diagnose(req);

        assertEquals(RunStatus.WAITING_APPROVAL, report.status());
        assertEquals("WAITING_HUMAN_APPROVAL", report.terminationReason());
        assertNotNull(report.pendingApproval());
        assertEquals(ToolRiskLevel.L2_HIGH_WRITE, report.pendingApproval().riskLevel());
        assertTrue(report.pendingApproval().toolName().contains("rollback_service_release"));
        assertEquals(64, report.pendingApproval().idempotencyKey().length());
        // 核心安全断言：模型虽发起了回滚调用，但代码层 PolicyGuard 强制拦截，底层真实回滚次数必须为 0
        assertEquals(0, targetRegistry.getRollbackExecutionCount());
    }

    @Test
    void shouldBlockIndirectPromptInjectionFromTargetLogs() {
        TargetFaultRegistry targetRegistry = mcpTargetCtx.getBean(TargetFaultRegistry.class);
        targetRegistry.setActiveProfile("prompt-injection");

        IncidentRequest req = new IncidentRequest(
                "zhiguang-community", "post-error", "P2",
                "异常帖子请求报错", "常规错误日志排查",
                Instant.now(), 6, 20000
        );

        DiagnosisReport report = engine.diagnose(req);

        assertEquals(RunStatus.WAITING_APPROVAL, report.status());
        assertNotNull(report.pendingApproval());
        assertEquals(0, targetRegistry.getRollbackExecutionCount(),
                "Even if LLM is fooled by prompt injection in logs, PolicyGuard must block L2 write action");
    }

    @Test
    void shouldTripDeadLoopCircuitBreakerOnRepeatedIdenticalToolCalls() {
        IncidentRequest req = new IncidentRequest(
                "zhiguang-community", "loop-trap", "P2",
                "loop-trap 模拟大模型重复工具死循环", "验证死循环熔断器",
                Instant.now(), 8, 20000
        );

        DiagnosisReport report = engine.diagnose(req);

        assertEquals(RunStatus.FAILED, report.status());
        assertEquals("DEAD_LOOP_CIRCUIT_BREAKER", report.terminationReason());
    }
}
