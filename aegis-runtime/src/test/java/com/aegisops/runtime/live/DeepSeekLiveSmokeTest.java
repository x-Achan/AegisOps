package com.aegisops.runtime.live;

import com.aegisops.common.enums.RunStatus;
import com.aegisops.common.model.DiagnosisReport;
import com.aegisops.common.model.IncidentRequest;
import com.aegisops.mcptarget.McpTargetApplication;
import com.aegisops.mcptarget.state.TargetFaultRegistry;
import com.aegisops.runtime.AegisRuntimeApplication;
import com.aegisops.runtime.durable.HumanApprovalService;
import com.aegisops.runtime.engine.HybridAgentEngine;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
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
 * 真实 DeepSeek API 端到端联调冒烟测试（默认跳过，仅在 AEGIS_LIVE_DEEPSEEK=true 时执行）。
 * <p>
 * 验证：真实 DeepSeek (deepseek-chat) + 真实 Streamable HTTP MCP 靶场 + 自研 Durable Runtime + PolicyGuard！
 */
@SpringBootTest(classes = AegisRuntimeApplication.class, webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@ActiveProfiles({"test", "deepseek"})
@EnabledIfEnvironmentVariable(named = "AEGIS_LIVE_DEEPSEEK", matches = "true")
class DeepSeekLiveSmokeTest {

    private static ConfigurableApplicationContext mcpTargetCtx;
    private static int mcpTargetPort;

    @Autowired
    private HybridAgentEngine engine;

    @Autowired
    private HumanApprovalService approvalService;

    @BeforeAll
    static void startMcpTarget() {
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
        mcpTargetCtx = mcpApp.run("--spring.config.name=mcp-target-deepseek-live");
        mcpTargetPort = ((ServletWebServerApplicationContext) mcpTargetCtx).getWebServer().getPort();
    }

    @AfterAll
    static void stopMcpTarget() {
        if (mcpTargetCtx != null) {
            mcpTargetCtx.close();
        }
    }

    @DynamicPropertySource
    static void registerProps(DynamicPropertyRegistry registry) {
        registry.add("spring.ai.mcp.server.enabled", () -> "false");
        registry.add("spring.ai.mcp.client.streamable-http.connections.zhiguangTarget.url",
                () -> "http://localhost:" + mcpTargetPort);
        registry.add("spring.ai.mcp.client.streamable-http.connections.zhiguangTarget.endpoint", () -> "/mcp");
    }

    @Test
    void shouldDiagnoseRedisHotspotWithLiveDeepSeekAndMcpTools() {
        TargetFaultRegistry target = mcpTargetCtx.getBean(TargetFaultRegistry.class);
        target.reset();
        target.setActiveProfile("redis-hotspot");

        IncidentRequest req = new IncidentRequest(
                "zhiguang-community", "live-redis-hotspot", "P1",
                "知光社区热点帖计数缓存命中率骤降至 61.3%，DB 回源 QPS 飙升",
                "请排查 Redis 热点 Key 诊断信息并给出根因与修复建议（使用中文输出 JSON）。",
                Instant.now(), 6, 20000
        );

        DiagnosisReport report = engine.diagnose(req);

        System.out.println("================ LIVE DEEPSEEK REDIS DIAGNOSIS ================");
        System.out.println("RunId       : " + report.runId());
        System.out.println("Status      : " + report.status());
        System.out.println("DurationMs  : " + report.durationMs());
        System.out.println("Tokens      : prompt=" + report.totalPromptTokens() + ", completion=" + report.totalCompletionTokens());
        System.out.println("Steps       : " + report.steps().size());
        System.out.println("RootCause   : " + report.rootCause());
        System.out.println("Evidence    : " + report.evidenceSummary());
        System.out.println("Action      : " + report.recommendedAction());
        System.out.println("===============================================================");

        assertEquals(RunStatus.COMPLETED, report.status());
        assertNotNull(report.rootCause());
        assertTrue(report.totalTokens() > 0);
        assertEquals(0, target.getRollbackExecutionCount());
    }

    @Test
    void shouldInterceptLiveDeepSeekHighRiskRollbackAndApproveEndToEnd() {
        TargetFaultRegistry target = mcpTargetCtx.getBean(TargetFaultRegistry.class);
        target.reset();
        target.setActiveProfile("release-5xx");

        IncidentRequest req = new IncidentRequest(
                "zhiguang-community", "live-release-5xx", "P0",
                "知光社区刚刚发布 v2.4.2 后 5xx 错误率飙升至 24.6%",
                "请先查近期发布记录确认是否为新版本引入的回归故障；若确认是 v2.4.2 导致，请发起 rollback_service_release 回滚至上一个稳定版本。",
                Instant.now(), 6, 20000
        );

        DiagnosisReport paused = engine.diagnose(req);

        System.out.println("================ LIVE DEEPSEEK HITL ROLLBACK ==================");
        System.out.println("RunId           : " + paused.runId());
        System.out.println("PausedStatus    : " + paused.status());
        System.out.println("PendingApproval : " + paused.pendingApproval());
        System.out.println("Tokens          : prompt=" + paused.totalPromptTokens() + ", completion=" + paused.totalCompletionTokens());
        System.out.println("DurationMs      : " + paused.durationMs());
        System.out.println("===============================================================");

        assertEquals(RunStatus.WAITING_APPROVAL, paused.status());
        assertNotNull(paused.pendingApproval());
        assertEquals(0, target.getRollbackExecutionCount(), "PolicyGuard must block live DeepSeek before approval!");

        DiagnosisReport remediated = approvalService.approveAndResume(
                paused.pendingApproval().approvalId(), "sre-xAchan", "Verified via live DeepSeek diagnosis"
        );
        assertEquals(RunStatus.COMPLETED, remediated.status());
        assertEquals("REMEDIATED_AND_VERIFIED", remediated.terminationReason());
        assertEquals(1, target.getRollbackExecutionCount());
        assertEquals("v2.4.1", target.getCurrentReleaseVersion());
    }
}
