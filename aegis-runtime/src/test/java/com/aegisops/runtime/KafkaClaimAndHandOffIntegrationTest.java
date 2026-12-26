package com.aegisops.runtime;

import com.aegisops.common.enums.RunStatus;
import com.aegisops.common.model.IncidentRequest;
import com.aegisops.mcptarget.McpTargetApplication;
import com.aegisops.mcptarget.state.TargetFaultRegistry;
import com.aegisops.mockllm.MockLlmApplication;
import com.aegisops.runtime.async.IncidentIngestService;
import com.aegisops.runtime.async.KafkaTopics;
import com.aegisops.runtime.async.TraceEventPipeline;
import com.aegisops.runtime.persistence.AgentRunEntity;
import com.aegisops.runtime.persistence.AgentRunRepository;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.web.servlet.context.ServletWebServerApplicationContext;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;

import java.time.Instant;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Phase 3 真实嵌入式 Apache Kafka 集成测试：
 * 验证 IncidentIngestService -> Kafka agent.incident.dispatch (Claim & Hand-off 手动 ack 移交虚拟线程)
 * -> HybridAgentEngine 异步诊断落库 COMPLETED -> Kafka agent.trace.events 异步收集完整 Trace！
 */
@SpringBootTest(classes = AegisRuntimeApplication.class, webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@ActiveProfiles("test")
@DirtiesContext
@EmbeddedKafka(partitions = 1, topics = {KafkaTopics.INCIDENT_DISPATCH, KafkaTopics.TRACE_EVENTS})
class KafkaClaimAndHandOffIntegrationTest {

    private static ConfigurableApplicationContext mockLlmCtx;
    private static ConfigurableApplicationContext mcpTargetCtx;
    private static int mockLlmPort;
    private static int mcpTargetPort;

    @Autowired
    private IncidentIngestService ingestService;

    @Autowired
    private AgentRunRepository runRepo;

    @Autowired
    private TraceEventPipeline tracePipeline;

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
        mockLlmCtx = mockApp.run("--spring.config.name=mock-llm-kafka-test");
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
        mcpTargetCtx = mcpApp.run("--spring.config.name=mcp-target-kafka-test");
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
        registry.add("aegis.kafka.enabled", () -> "true");
        registry.add("spring.kafka.bootstrap-servers", () -> "${spring.embedded.kafka.brokers}");
        registry.add("spring.ai.openai.base-url", () -> "http://localhost:" + mockLlmPort);
        registry.add("spring.ai.openai.api-key", () -> "test-mock-key");
        registry.add("spring.ai.mcp.client.streamable-http.connections.zhiguangTarget.url",
                () -> "http://localhost:" + mcpTargetPort);
        registry.add("spring.ai.mcp.client.streamable-http.connections.zhiguangTarget.endpoint", () -> "/mcp");
    }

    @BeforeEach
    void resetState() {
        tracePipeline.clearTraces();
        mcpTargetCtx.getBean(TargetFaultRegistry.class).reset();
    }

    @Test
    void shouldDispatchViaKafkaClaimAndHandOffAndCollectAsyncTrace() throws Exception {
        mcpTargetCtx.getBean(TargetFaultRegistry.class).setActiveProfile("redis-hotspot");

        IncidentRequest req = new IncidentRequest(
                "zhiguang-community", "kafka-async-redis", "P1",
                "Kafka 异步派发 Redis 热点排查", "验证 Claim & Hand-off 与 Trace 管道",
                Instant.now(), 6, 20000
        );

        IncidentIngestService.IngestResult ingested = ingestService.ingestAsync(req);
        assertTrue(ingested.acceptedNewRun());
        assertNotNull(ingested.runId());

        // 轮询等待 Kafka 消费 -> 虚拟线程异步执行 -> MySQL 状态流转 COMPLETED
        long deadline = System.currentTimeMillis() + 15_000;
        AgentRunEntity completed = null;
        while (System.currentTimeMillis() < deadline) {
            AgentRunEntity cur = runRepo.findById(ingested.runId()).orElseThrow();
            if (cur.status() == RunStatus.COMPLETED) {
                completed = cur;
                break;
            }
            Thread.sleep(100);
        }

        assertNotNull(completed, "Run dispatched to Kafka should complete asynchronously");
        assertEquals(RunStatus.COMPLETED, completed.status());
        assertTrue(completed.tokensUsed() > 0);

        // 等待异步 Trace 消费者从 Kafka agent.trace.events 落库采集
        long traceDeadline = System.currentTimeMillis() + 10_000;
        boolean traceReceived = false;
        while (System.currentTimeMillis() < traceDeadline) {
            if (tracePipeline.snapshotTraces().stream().anyMatch(t -> ingested.runId().equals(t.runId()))) {
                traceReceived = true;
                break;
            }
            Thread.sleep(100);
        }
        assertTrue(traceReceived, "TraceEventPipeline should consume async trace event from Kafka");
    }
}
