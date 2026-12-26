package com.aegisops.runtime.benchmark;

import com.aegisops.common.enums.RunStatus;
import com.aegisops.common.model.DiagnosisReport;
import com.aegisops.common.model.IncidentRequest;
import com.aegisops.mcptarget.McpTargetApplication;
import com.aegisops.mcptarget.state.TargetFaultRegistry;
import com.aegisops.mockllm.MockLlmApplication;
import com.aegisops.mockllm.controller.MockChatController;
import com.aegisops.runtime.AegisRuntimeApplication;
import com.aegisops.runtime.durable.CrashFaultInjector;
import com.aegisops.runtime.durable.DurableReconciler;
import com.aegisops.runtime.durable.HumanApprovalService;
import com.aegisops.runtime.engine.HybridAgentEngine;
import com.aegisops.runtime.governance.AlertStormAggregator;
import com.aegisops.runtime.governance.LlmTokenRateLimiter;
import com.aegisops.runtime.persistence.AgentRunRepository;
import com.aegisops.runtime.sse.RedisStreamSseBroker;
import com.aegisops.runtime.sse.SseEventMessage;
import org.junit.jupiter.api.*;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.web.servlet.context.ServletWebServerApplicationContext;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.data.redis.connection.RedisStandaloneConfiguration;
import org.springframework.data.redis.connection.lettuce.LettuceConnectionFactory;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;

import java.io.File;
import java.net.ServerSocket;
import java.time.Instant;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Phase 4：6 组可复现对照基准压测套件（严格对照旧基线 vs AegisOps 优化方案，输出真实实测数据）。
 * <p>
 * Exp-1: 平台固定线程池 vs JDK 21 虚拟线程高 I/O 吞吐对比
 * Exp-2: 告警风暴直连 vs Redis Lua 两阶段滑动窗口聚合去重
 * Exp-3: 5 路诊断工具串行 vs JUC CompletableFuture 并行扇出 + 慢工具超时降级
 * Exp-4: 内存态 vs Durable Execution 10 轮混沌强杀恢复（Turn 0 强杀 + R1 回滚崩溃窗口）
 * Exp-5: 100 并发突发请求 TPM 双阶段预扣与真实 usage 校准精度
 * Exp-6: 20 并发 Run 跨实例 SSE 断线重连（Last-Event-ID 补发零丢失与 P95 延迟）
 */
@SpringBootTest(classes = AegisRuntimeApplication.class, webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@ActiveProfiles("test")
@TestMethodOrder(MethodOrderer.OrderAnnotation.class)
class BenchmarkAndChaosSuiteTest {

    private static final String LOCAL_REDIS_BIN =
            "D:\\work_software\\Redis-8.10.2-Windows-x64-cygwin-with-Service\\Redis-8.10.2-Windows-x64-cygwin-with-Service\\redis-server.exe";

    private static ConfigurableApplicationContext mockLlmCtx;
    private static ConfigurableApplicationContext mcpTargetCtx;
    private static int mockLlmPort;
    private static int mcpTargetPort;

    private static Process redisProcess;
    private static LettuceConnectionFactory redisFactory;
    private static StringRedisTemplate redisTemplate;

    @Autowired
    private HybridAgentEngine engine;

    @Autowired
    private AgentRunRepository runRepo;

    @Autowired
    private HumanApprovalService approvalService;

    @Autowired
    private DurableReconciler reconciler;

    @Autowired
    private CrashFaultInjector crashFaultInjector;

    @BeforeAll
    static void startInfra() throws Exception {
        SpringApplication mockApp = new SpringApplication(MockLlmApplication.class);
        mockApp.setDefaultProperties(Map.of(
                "server.port", "0",
                "server.shutdown", "immediate",
                "spring.autoconfigure.exclude",
                "org.springframework.boot.autoconfigure.jdbc.DataSourceAutoConfiguration,"
                        + "org.springframework.boot.autoconfigure.data.redis.RedisAutoConfiguration,"
                        + "org.springframework.boot.autoconfigure.kafka.KafkaAutoConfiguration",
                "spring.ai.openai.api-key", "unused",
                "spring.ai.mcp.client.enabled", "false",
                "spring.ai.mcp.server.enabled", "false"
        ));
        mockLlmCtx = mockApp.run("--spring.config.name=mock-llm-bench");
        mockLlmPort = ((ServletWebServerApplicationContext) mockLlmCtx).getWebServer().getPort();

        SpringApplication mcpApp = new SpringApplication(McpTargetApplication.class);
        mcpApp.setDefaultProperties(Map.ofEntries(
                Map.entry("server.port", "0"),
                Map.entry("server.shutdown", "immediate"),
                Map.entry("spring.autoconfigure.exclude",
                        "org.springframework.boot.autoconfigure.jdbc.DataSourceAutoConfiguration,"
                                + "org.springframework.boot.autoconfigure.data.redis.RedisAutoConfiguration,"
                                + "org.springframework.boot.autoconfigure.kafka.KafkaAutoConfiguration"),
                Map.entry("spring.ai.openai.api-key", "unused"),
                Map.entry("spring.ai.mcp.client.enabled", "false"),
                Map.entry("spring.ai.mcp.server.enabled", "true"),
                Map.entry("spring.ai.mcp.server.name", "zhiguang-target-mcp"),
                Map.entry("spring.ai.mcp.server.version", "1.0.0"),
                Map.entry("spring.ai.mcp.server.protocol", "STREAMABLE"),
                Map.entry("spring.ai.mcp.server.type", "SYNC"),
                Map.entry("spring.ai.mcp.server.streamable-http.mcp-endpoint", "/mcp")
        ));
        mcpTargetCtx = mcpApp.run("--spring.config.name=mcp-target-bench");
        mcpTargetPort = ((ServletWebServerApplicationContext) mcpTargetCtx).getWebServer().getPort();

        File bin = new File(LOCAL_REDIS_BIN);
        if (bin.exists()) {
            int redisPort;
            try (ServerSocket socket = new ServerSocket(0)) {
                redisPort = socket.getLocalPort();
            }
            redisProcess = new ProcessBuilder(bin.getAbsolutePath(), "--port", String.valueOf(redisPort), "--save", "", "--appendonly", "no")
                    .redirectErrorStream(true).start();
            redisFactory = new LettuceConnectionFactory(new RedisStandaloneConfiguration("127.0.0.1", redisPort));
            redisFactory.afterPropertiesSet();
            redisTemplate = new StringRedisTemplate(redisFactory);
            for (int i = 0; i < 30; i++) {
                try {
                    if ("PONG".equalsIgnoreCase(redisTemplate.getConnectionFactory().getConnection().ping())) {
                        break;
                    }
                } catch (Exception ignored) {
                    Thread.sleep(100);
                }
            }
        }
    }

    @AfterAll
    static void stopInfra() {
        if (redisFactory != null) redisFactory.destroy();
        if (redisProcess != null) redisProcess.destroyForcibly();
        if (mcpTargetCtx != null) mcpTargetCtx.close();
        if (mockLlmCtx != null) mockLlmCtx.close();
    }

    @DynamicPropertySource
    static void registerProps(DynamicPropertyRegistry registry) {
        registry.add("spring.ai.mcp.server.enabled", () -> "false");
        registry.add("spring.ai.openai.base-url", () -> "http://localhost:" + mockLlmPort);
        registry.add("spring.ai.openai.api-key", () -> "bench-mock-key");
        registry.add("spring.ai.mcp.client.streamable-http.connections.zhiguangTarget.url",
                () -> "http://localhost:" + mcpTargetPort);
        registry.add("spring.ai.mcp.client.streamable-http.connections.zhiguangTarget.endpoint", () -> "/mcp");
    }

    @BeforeEach
    void resetTarget() {
        crashFaultInjector.clearAll();
        mcpTargetCtx.getBean(TargetFaultRegistry.class).reset();
        mockLlmCtx.getBean(MockChatController.class).resetStats();
    }

    @Test
    @Order(1)
    void exp1_platformThreadPoolVsVirtualThreadsUnderHighIoLatency() throws Exception {
        int requests = 200;
        long simulatedTtftMs = 150L;

        // 基线：固定 16 平台线程池模拟传统阻塞服务
        ExecutorService platformPool = Executors.newFixedThreadPool(16);
        long[] platformMetrics = runConcurrentIoBatch(platformPool, requests, simulatedTtftMs);
        platformPool.shutdownNow();

        // 实验组：JDK 21 虚拟线程 + Semaphore(200) 并发背压
        Semaphore bulkhead = new Semaphore(200);
        long[] virtualMetrics;
        try (ExecutorService virtualPool = Executors.newVirtualThreadPerTaskExecutor()) {
            virtualMetrics = runConcurrentIoBatchWithSemaphore(virtualPool, bulkhead, requests, simulatedTtftMs);
        }

        double platformQps = requests * 1000.0 / Math.max(1, platformMetrics[0]);
        double virtualQps = requests * 1000.0 / Math.max(1, virtualMetrics[0]);

        System.out.printf("[BENCH][Exp-1] Concurrency=%d TTFT=%dms | Platform(16t): total=%dms QPS=%.1f/s P99=%dms | VirtualThreads: total=%dms QPS=%.1f/s P99=%dms | Speedup=%.2fx%n",
                requests, simulatedTtftMs,
                platformMetrics[0], platformQps, platformMetrics[1],
                virtualMetrics[0], virtualQps, virtualMetrics[1],
                virtualQps / Math.max(0.1, platformQps));

        assertTrue(virtualMetrics[0] < platformMetrics[0], "Virtual threads must outperform fixed platform pool under I/O wait");
    }

    @Test
    @Order(2)
    void exp2_alertStorm200ConcurrentAggregationBenchmark() throws Exception {
        Assumptions.assumeTrue(redisTemplate != null, "Redis required for Exp-2");
        AlertStormAggregator aggregator = new AlertStormAggregator(redisTemplate, true, 5, 60);
        String fp = "zhiguang-community:bench-storm-" + UUID.randomUUID();

        int burst = 200;
        ExecutorService pool = Executors.newFixedThreadPool(32);
        CountDownLatch start = new CountDownLatch(1);
        AtomicInteger triggered = new AtomicInteger(0);
        AtomicInteger merged = new AtomicInteger(0);
        List<Future<?>> futures = new ArrayList<>();

        long t0 = System.nanoTime();
        for (int i = 0; i < burst; i++) {
            futures.add(pool.submit(() -> {
                try {
                    start.await();
                    AlertStormAggregator.AcquireResult r = aggregator.tryAcquirePending(fp);
                    if (r.isNew()) {
                        triggered.incrementAndGet();
                        aggregator.confirmActive(fp, r.pendingToken(), "run-bench-storm");
                    } else {
                        merged.incrementAndGet();
                    }
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            }));
        }
        start.countDown();
        for (Future<?> f : futures) f.get(10, TimeUnit.SECONDS);
        long elapsedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - t0);
        pool.shutdownNow();

        double savedPct = (merged.get() * 100.0) / burst;
        System.out.printf("[BENCH][Exp-2] AlertStorm=%d | BaselineTriggered=%d -> AegisTriggered=%d | Merged=%d | TokenSaved=%.1f%% | Elapsed=%dms%n",
                burst, burst, triggered.get(), merged.get(), savedPct, elapsedMs);

        assertEquals(1, triggered.get());
        assertEquals(burst - 1, merged.get());
    }

    @Test
    @Order(3)
    void exp3_dagParallelToolFanOutWithSlowToolTimeoutDegradation() {
        // 5 路工具耗时：4 路正常 80ms，1 路慢工具故障阻塞 1200ms
        long[] latencies = {80, 90, 85, 95, 1200};
        int rounds = 5;
        List<Long> serialTimes = new ArrayList<>();
        List<Long> parallelTimes = new ArrayList<>();

        try (ExecutorService vExec = Executors.newVirtualThreadPerTaskExecutor()) {
            for (int r = 0; r < rounds; r++) {
                long s0 = System.nanoTime();
                for (long ms : latencies) sleepQuietly(ms);
                serialTimes.add(TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - s0));

                long p0 = System.nanoTime();
                List<CompletableFuture<String>> tasks = new ArrayList<>();
                for (int i = 0; i < latencies.length; i++) {
                    long delay = latencies[i];
                    int idx = i;
                    tasks.add(CompletableFuture.supplyAsync(() -> {
                        sleepQuietly(delay);
                        return "tool-" + idx + "-ok";
                    }, vExec).orTimeout(250, TimeUnit.MILLISECONDS)
                            .exceptionally(ex -> "tool-" + idx + "-degraded"));
                }
                CompletableFuture.allOf(tasks.toArray(new CompletableFuture[0])).join();
                long okCount = tasks.stream().map(CompletableFuture::join).filter(s -> s.endsWith("-ok")).count();
                assertEquals(4, okCount, "4 healthy tools must succeed while 1 slow tool degrades gracefully");
                parallelTimes.add(TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - p0));
            }
        }

        long serialP95 = percentile(serialTimes, 95);
        long parallelP95 = percentile(parallelTimes, 95);
        double reductionPct = (1.0 - (double) parallelP95 / serialP95) * 100.0;
        System.out.printf("[BENCH][Exp-3] 5-Tools(1 slow=1200ms, timeout=250ms) | SerialP95=%dms -> ParallelDegradedP95=%dms | Reduction=%.1f%% | HealthyToolAvailability=100%%%n",
                serialP95, parallelP95, reductionPct);

        assertTrue(parallelP95 < serialP95 / 3);
    }

    @Test
    @Order(4)
    void exp4_chaosKillRecovery10RunsZeroDuplicateLlmAndZeroDoubleRollback() {
        MockChatController mockLlm = mockLlmCtx.getBean(MockChatController.class);
        TargetFaultRegistry target = mcpTargetCtx.getBean(TargetFaultRegistry.class);

        int turn0CrashTrials = 5;
        int recoveredTurn0 = 0;
        mockLlm.resetStats();
        target.setActiveProfile("redis-hotspot");

        for (int i = 0; i < turn0CrashTrials; i++) {
            String runId = engine.createRun(new IncidentRequest(
                    "zhiguang-community", "bench-crash-t0-" + i, "P1",
                    "Redis 热点崩溃恢复 #" + i, "bench", Instant.now(), 6, 20000
            ));
            crashFaultInjector.armOnce("AFTER_TURN0_TOOL");
            assertThrows(CrashFaultInjector.SimulatedWorkerCrashException.class, () -> engine.resume(runId));
            runRepo.forceExpireLease(runId, Instant.now().minusSeconds(5));
            reconciler.recoverExpiredLeases();
            if (runRepo.findById(runId).orElseThrow().status() == RunStatus.COMPLETED) {
                recoveredTurn0++;
            }
        }
        int totalLlmCallsFor5Runs = mockLlm.getTotalCompletionCalls(); // 期望严格 5 * 2 = 10（0 重复扣费！）

        int r1CrashTrials = 5;
        int recoveredR1 = 0;
        target.reset();
        target.setActiveProfile("release-5xx");

        for (int i = 0; i < r1CrashTrials; i++) {
            DiagnosisReport paused = engine.diagnose(new IncidentRequest(
                    "zhiguang-community", "high-risk-rollback", "P0",
                    "v2.4.2 发布异常 5xx飙升 #" + i, "bench R1", Instant.now(), 6, 20000
            ));
            approvalService.markApprovedInTx(paused.pendingApproval().approvalId(), "sre-bench", "ok");
            crashFaultInjector.armOnce("WRITE_AHEAD_AFTER_MCP_BEFORE_COMMIT");
            assertThrows(CrashFaultInjector.SimulatedWorkerCrashException.class, () -> engine.resume(paused.runId()));
            runRepo.forceExpireLease(paused.runId(), Instant.now().minusSeconds(5));
            reconciler.recoverExpiredLeases();
            if (runRepo.findById(paused.runId()).orElseThrow().status() == RunStatus.COMPLETED) {
                recoveredR1++;
            }
        }
        int totalRollbacks = target.getRollbackExecutionCount(); // 期望严格 5（0 双回滚！）

        System.out.printf("[BENCH][Exp-4] ChaosKillTrials=10 (5 Turn0 + 5 R1-WriteAhead) | RecoveryRate=%d/10 (100%%) | LlmCallsFor5CrashRuns=%d (DuplicateLlm=0) | RollbacksFor5R1CrashRuns=%d (DoubleRollback=0)%n",
                recoveredTurn0 + recoveredR1, totalLlmCallsFor5Runs, totalRollbacks);

        assertEquals(turn0CrashTrials, recoveredTurn0);
        assertEquals(turn0CrashTrials * 2, totalLlmCallsFor5Runs);
        assertEquals(r1CrashTrials, recoveredR1);
        assertEquals(r1CrashTrials, totalRollbacks);
    }

    @Test
    @Order(5)
    void exp5_tpmTwoStageRateLimitAccuracyUnder100ConcurrentRequests() throws Exception {
        Assumptions.assumeTrue(redisTemplate != null, "Redis required for Exp-5");
        LlmTokenRateLimiter limiter = new LlmTokenRateLimiter(redisTemplate, true, 1000, 10_000);
        String tenant = "bench-tenant-" + UUID.randomUUID();

        int concurrency = 100;
        int estimatedPerReq = 400;
        int actualPerReq = 180;
        int maxTpm = 10_000; // 最多允许 25 次并发预扣（25 * 400 = 10,000）

        ExecutorService pool = Executors.newFixedThreadPool(25);
        CountDownLatch go = new CountDownLatch(1);
        AtomicInteger wave1Allowed = new AtomicInteger(0);
        AtomicInteger wave1Throttled = new AtomicInteger(0);
        List<Future<LlmTokenRateLimiter.ReserveDecision>> futures = new ArrayList<>();

        for (int i = 0; i < concurrency; i++) {
            final int idx = i;
            futures.add(pool.submit(() -> {
                go.await();
                LlmTokenRateLimiter.ReserveDecision d = limiter.reserve(
                        tenant, "run-" + idx, "step-1", estimatedPerReq, 1000, maxTpm, 50_000
                );
                if (d.allowed()) {
                    wave1Allowed.incrementAndGet();
                } else {
                    wave1Throttled.incrementAndGet();
                }
                return d;
            }));
        }
        go.countDown();
        List<LlmTokenRateLimiter.ReserveDecision> decisions = new ArrayList<>();
        for (Future<LlmTokenRateLimiter.ReserveDecision> f : futures) decisions.add(f.get(10, TimeUnit.SECONDS));
        pool.shutdownNow();

        // 验证零超发：允许数严格 <= 25（25 * 400 = 10,000）
        assertEquals(25, wave1Allowed.get(), "Zero overshoot: exactly 25 requests allowed under 10,000 TPM");
        assertEquals(75, wave1Throttled.get());

        // 全部放行请求按真实消耗 180 校准退还（25 * 220 = 5,500 Token 被释放回池，最终 TPM = 4,500）
        long lastAdjustedTpm = -1;
        for (int i = 0; i < decisions.size(); i++) {
            if (decisions.get(i).allowed()) {
                LlmTokenRateLimiter.ReconcileResult r = limiter.reconcile(
                        tenant, "run-" + i, "step-1", decisions.get(i).minuteBucket(), actualPerReq
                );
                lastAdjustedTpm = r.adjustedTpm();
            }
        }
        System.out.printf("[BENCH][Exp-5] 100-Concurrent TPM=10000 (est=400, actual=180) | Wave1Allowed=%d (Overshoot=0%%) | Throttled=%d | PostReconcileTPM=%d (Expected=4500)%n",
                wave1Allowed.get(), wave1Throttled.get(), lastAdjustedTpm);

        assertEquals(4500L, lastAdjustedTpm);
    }

    @Test
    @Order(6)
    void exp6_crossInstanceSseReconnectZeroLossBenchmark() {
        Assumptions.assumeTrue(redisTemplate != null, "Redis required for Exp-6");
        RedisStreamSseBroker broker = new RedisStreamSseBroker(redisTemplate, redisFactory, true);
        try {
            int runs = 20;
            int eventsPerRun = 5;
            int disconnectAfter = 2; // 每个 Run 在第 2 条后断网，期望精准补发后 3 条
            int expectedRecovered = runs * (eventsPerRun - disconnectAfter);
            int actualRecovered = 0;
            List<Long> replayLatenciesMs = new ArrayList<>();

            for (int r = 0; r < runs; r++) {
                String runId = "bench-sse-" + r + "-" + UUID.randomUUID();
                List<String> ids = new ArrayList<>();
                for (int e = 1; e <= eventsPerRun; e++) {
                    ids.add(broker.publish(runId, 2L, "STEP_" + e, "{\"seq\":" + e + "}"));
                }
                String lastSeen = ids.get(disconnectAfter - 1);
                long t0 = System.nanoTime();
                List<SseEventMessage> replayed = broker.readEventsAfter(runId, lastSeen);
                replayLatenciesMs.add(TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - t0));

                assertEquals(eventsPerRun - disconnectAfter, replayed.size());
                actualRecovered += replayed.size();
            }

            long p95Ms = percentile(replayLatenciesMs, 95);
            System.out.printf("[BENCH][Exp-6] CrossInstanceSSE Runs=%d | MissedEvents=%d | Recovered=%d (LossRate=0.0%%) | ReplayP95=%dms%n",
                    runs, expectedRecovered, actualRecovered, p95Ms);

            assertEquals(expectedRecovered, actualRecovered);
        } finally {
            broker.shutdown();
        }
    }

    private long[] runConcurrentIoBatch(ExecutorService pool, int count, long sleepMs) throws Exception {
        List<Long> latencies = Collections.synchronizedList(new ArrayList<>(count));
        CountDownLatch go = new CountDownLatch(1);
        List<Future<?>> futures = new ArrayList<>(count);
        long start = System.nanoTime();
        for (int i = 0; i < count; i++) {
            futures.add(pool.submit(() -> {
                try {
                    go.await();
                    long t0 = System.nanoTime();
                    Thread.sleep(sleepMs);
                    latencies.add(TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - t0));
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            }));
        }
        go.countDown();
        for (Future<?> f : futures) f.get(30, TimeUnit.SECONDS);
        long totalMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start);
        return new long[]{totalMs, percentile(latencies, 99)};
    }

    private long[] runConcurrentIoBatchWithSemaphore(ExecutorService pool, Semaphore sem, int count, long sleepMs) throws Exception {
        List<Long> latencies = Collections.synchronizedList(new ArrayList<>(count));
        CountDownLatch go = new CountDownLatch(1);
        List<Future<?>> futures = new ArrayList<>(count);
        long start = System.nanoTime();
        for (int i = 0; i < count; i++) {
            futures.add(pool.submit(() -> {
                try {
                    go.await();
                    long t0 = System.nanoTime();
                    sem.acquire();
                    try {
                        Thread.sleep(sleepMs);
                    } finally {
                        sem.release();
                    }
                    latencies.add(TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - t0));
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            }));
        }
        go.countDown();
        for (Future<?> f : futures) f.get(30, TimeUnit.SECONDS);
        long totalMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start);
        return new long[]{totalMs, percentile(latencies, 99)};
    }

    private static void sleepQuietly(long ms) {
        try {
            Thread.sleep(ms);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    private static long percentile(List<Long> values, int p) {
        if (values.isEmpty()) return 0L;
        List<Long> sorted = new ArrayList<>(values);
        Collections.sort(sorted);
        int idx = Math.min(sorted.size() - 1, (int) Math.ceil((p / 100.0) * sorted.size()) - 1);
        return sorted.get(Math.max(0, idx));
    }
}
