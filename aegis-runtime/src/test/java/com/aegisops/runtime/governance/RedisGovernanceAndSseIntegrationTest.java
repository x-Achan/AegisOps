package com.aegisops.runtime.governance;

import com.aegisops.runtime.async.IncidentDispatchProducer;
import com.aegisops.runtime.async.PreciseDelayScheduler;
import com.aegisops.runtime.persistence.AgentRunRepository;
import com.aegisops.runtime.sse.RedisStreamSseBroker;
import com.aegisops.runtime.sse.SseEventMessage;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;
import org.springframework.data.redis.connection.RedisStandaloneConfiguration;
import org.springframework.data.redis.connection.lettuce.LettuceConnectionFactory;
import org.springframework.data.redis.core.StringRedisTemplate;

import java.io.File;
import java.net.ServerSocket;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Phase 3 真实 Redis 8 集成测试（动态拉起独立隔离端口临时 redis-server，测完即销毁，绝不污染 6379）：
 * 1. 两阶段告警风暴聚合 Lua（20 并发严格只放行 1 条，且支持 DB 失败回滚防丢单）；
 * 2. TPM + RPM + 单任务 Budget 双阶段 Lua 预扣与幂等多退少补校准；
 * 3. 非阻塞 Redis Streams + 单共享 Pub/Sub 跨实例 SSE 断线重连（Last-Event-ID 零丢事件补发）；
 * 4. Redis ZSet + Lua 精确延迟调度原子弹出。
 */
class RedisGovernanceAndSseIntegrationTest {

    private static final String LOCAL_REDIS_BIN =
            "D:\\work_software\\Redis-8.10.2-Windows-x64-cygwin-with-Service\\Redis-8.10.2-Windows-x64-cygwin-with-Service\\redis-server.exe";

    private static Process redisProcess;
    private static LettuceConnectionFactory connectionFactory;
    private static StringRedisTemplate redisTemplate;

    @BeforeAll
    static void startIsolatedRedis() throws Exception {
        File bin = new File(LOCAL_REDIS_BIN);
        Assumptions.assumeTrue(bin.exists(), "Local redis-server.exe not found; skipping live Redis integration test");

        int port;
        try (ServerSocket socket = new ServerSocket(0)) {
            port = socket.getLocalPort();
        }

        ProcessBuilder pb = new ProcessBuilder(
                bin.getAbsolutePath(),
                "--port", String.valueOf(port),
                "--save", "",
                "--appendonly", "no"
        );
        pb.redirectErrorStream(true);
        redisProcess = pb.start();

        // 等待临时 Redis 端口就绪
        RedisStandaloneConfiguration config = new RedisStandaloneConfiguration("127.0.0.1", port);
        connectionFactory = new LettuceConnectionFactory(config);
        connectionFactory.afterPropertiesSet();
        redisTemplate = new StringRedisTemplate(connectionFactory);

        boolean ready = false;
        for (int i = 0; i < 30; i++) {
            try {
                if ("PONG".equalsIgnoreCase(redisTemplate.getConnectionFactory().getConnection().ping())) {
                    ready = true;
                    break;
                }
            } catch (Exception ignored) {
                Thread.sleep(100);
            }
        }
        assertTrue(ready, "Isolated test Redis server failed to start on port " + port);
    }

    @AfterAll
    static void stopIsolatedRedis() {
        if (connectionFactory != null) {
            connectionFactory.destroy();
        }
        if (redisProcess != null) {
            redisProcess.destroyForcibly();
        }
    }

    @Test
    void shouldAggregateConcurrentAlertStormAndSupportPendingRollback() throws Exception {
        AlertStormAggregator aggregator = new AlertStormAggregator(redisTemplate, true, 5, 60);
        String fp = "zhiguang-community:storm-" + UUID.randomUUID();

        // 20 线程瞬间并发涌入同指纹告警 -> Lua 原子保证严格仅 1 条拿到 NEW_PENDING，其余 19 条 MERGED
        ExecutorService pool = Executors.newFixedThreadPool(20);
        CountDownLatch ready = new CountDownLatch(20);
        CountDownLatch go = new CountDownLatch(1);
        AtomicInteger newCount = new AtomicInteger(0);
        AtomicInteger mergedCount = new AtomicInteger(0);
        List<Future<AlertStormAggregator.AcquireResult>> futures = new ArrayList<>();

        for (int i = 0; i < 20; i++) {
            futures.add(pool.submit(() -> {
                ready.countDown();
                go.await();
                AlertStormAggregator.AcquireResult res = aggregator.tryAcquirePending(fp);
                if (res.isNew()) {
                    newCount.incrementAndGet();
                } else {
                    mergedCount.incrementAndGet();
                }
                return res;
            }));
        }
        ready.await();
        go.countDown();

        String winnerToken = null;
        for (Future<AlertStormAggregator.AcquireResult> f : futures) {
            AlertStormAggregator.AcquireResult r = f.get(5, TimeUnit.SECONDS);
            if (r.isNew()) {
                winnerToken = r.pendingToken();
            }
        }
        pool.shutdownNow();

        assertEquals(1, newCount.get(), "Exactly 1 alert must win the 60s aggregation window");
        assertEquals(19, mergedCount.get(), "Remaining 19 alerts must be atomically merged");
        assertEquals(20L, aggregator.currentMergedCount(fp));
        assertTrue(aggregator.confirmActive(fp, winnerToken, "run-storm-001"));

        // 验证阶段一失败原子 Lua 回滚（Review D3 + P0-3：释放后下条可抢占，且旧 token 绝不误删已确认的 ACTIVE 窗口）
        String fpRollback = "zhiguang-community:rollback-" + UUID.randomUUID();
        AlertStormAggregator.AcquireResult first = aggregator.tryAcquirePending(fpRollback);
        assertTrue(first.isNew());
        assertTrue(aggregator.releasePending(fpRollback, first.pendingToken()));

        AlertStormAggregator.AcquireResult retry = aggregator.tryAcquirePending(fpRollback);
        assertTrue(retry.isNew(), "After releasePending rollback, next alert must acquire cleanly");
        assertTrue(aggregator.confirmActive(fpRollback, retry.pendingToken(), "run-active-protected"));
        // 用旧 token 尝试释放已转为 ACTIVE 的键 -> Lua 原子拒绝，绝不误删！
        assertFalse(aggregator.releasePending(fpRollback, first.pendingToken()),
                "Stale pending token must NEVER delete another run's ACTIVE window");
        assertFalse(aggregator.tryAcquirePending(fpRollback).isNew(),
                "Protected ACTIVE window must still remain intact");
    }

    @Test
    void shouldEnforceTwoStageTpmRpmReserveAndIdempotentReconcile() {
        LlmTokenRateLimiter limiter = new LlmTokenRateLimiter(redisTemplate, true, 5, 1000);
        String tenant = "zhiguang-" + UUID.randomUUID();
        String runId = "run-rl-" + UUID.randomUUID();

        // 1. 预扣 800 Token（未超 1000 TPM 上限）-> 放行
        LlmTokenRateLimiter.ReserveDecision d1 = limiter.reserve(tenant, runId, "step-2", 800, 5, 1000, 5000);
        assertTrue(d1.allowed());
        assertEquals(800L, d1.currentTpm());

        // 2. 再次预扣 500 Token（800 + 500 > 1000）-> 触发 TPM_EXCEEDED 限流并返回 retryAfterMs
        LlmTokenRateLimiter.ReserveDecision d2 = limiter.reserve(tenant, runId, "step-3", 500, 5, 1000, 5000);
        assertFalse(d2.allowed());
        assertEquals("TPM_EXCEEDED", d2.reasonCode());
        assertTrue(d2.retryAfterMs() > 0);

        // 3. 阶段二校准：step-2 实际仅消耗 350 Token -> 自动退还 450 Token，TPM 降至 350！
        LlmTokenRateLimiter.ReconcileResult rec1 = limiter.reconcile(tenant, runId, "step-2", d1.minuteBucket(), 350);
        assertTrue(rec1.reconciled());
        assertEquals(-450L, rec1.deltaTokens());
        assertEquals(350L, rec1.adjustedTpm());

        // 4. 幂等校验：重复调用 reconcile 绝不二次退还！
        LlmTokenRateLimiter.ReconcileResult recDup = limiter.reconcile(tenant, runId, "step-2", d1.minuteBucket(), 350);
        assertFalse(recDup.reconciled());
        assertEquals(350L, recDup.adjustedTpm());

        // 5. 退还后再次申请 500 Token（350 + 500 = 850 <= 1000）-> 立即放行！
        LlmTokenRateLimiter.ReserveDecision d3 = limiter.reserve(tenant, runId, "step-3", 500, 5, 1000, 5000);
        assertTrue(d3.allowed());
        assertEquals(850L, d3.currentTpm());
    }

    @Test
    void shouldReplayMissedSseEventsAfterLastEventIdWithoutLossOrDuplicate() {
        RedisStreamSseBroker broker = new RedisStreamSseBroker(redisTemplate, connectionFactory, true);
        try {
            String runId = "run-sse-" + UUID.randomUUID();
            String id1 = broker.publish(runId, 2L, "TRIAGING_STARTED", "{\"seq\":1}");
            String id2 = broker.publish(runId, 2L, "LLM_TURN_COMPLETED", "{\"seq\":2}");
            String id3 = broker.publish(runId, 2L, "TOOL_CALLED", "{\"seq\":3}");
            String id4 = broker.publish(runId, 2L, "RUN_COMPLETED", "{\"seq\":4}");

            // 模拟前端收到 id2 后断网重连，携带 Last-Event-ID = id2 -> 非阻塞 XRANGE 精准补发 [id3, id4]
            List<SseEventMessage> missed = broker.readEventsAfter(runId, id2);
            assertEquals(2, missed.size());
            assertEquals(id3, missed.get(0).entryId());
            assertEquals("TOOL_CALLED", missed.get(0).type());
            assertEquals(id4, missed.get(1).entryId());
            assertEquals("RUN_COMPLETED", missed.get(1).type());

            // 从头订阅（无 Last-Event-ID）应拿到全部 4 条严格有序事件
            List<SseEventMessage> all = broker.readEventsAfter(runId, null);
            assertEquals(4, all.size());
            assertEquals(id1, all.get(0).entryId());
        } finally {
            broker.shutdown();
        }
    }

    @Test
    void shouldAtomicallyPopDueDelayedTasksFromRedisZSet() {
        IncidentDispatchProducer mockProducer = Mockito.mock(IncidentDispatchProducer.class);
        AgentRunRepository mockRunRepo = Mockito.mock(AgentRunRepository.class);
        Mockito.when(mockRunRepo.findById(Mockito.anyString())).thenReturn(Optional.empty());

        PreciseDelayScheduler scheduler = new PreciseDelayScheduler(redisTemplate, mockProducer, mockRunRepo, true);

        String dueRun = "run-due-" + UUID.randomUUID();
        String futureRun = "run-future-" + UUID.randomUUID();
        scheduler.scheduleDelayedDispatch(dueRun, 0L);
        scheduler.scheduleDelayedDispatch(futureRun, 60_000L);

        List<String> popped1 = scheduler.pollAndDispatchDue(20);
        assertTrue(popped1.contains(dueRun));
        assertFalse(popped1.contains(futureRun));
        Mockito.verify(mockProducer, Mockito.times(1)).dispatch(dueRun, dueRun);

        // 原子弹出后二次轮询不得重复弹出 dueRun
        List<String> popped2 = scheduler.pollAndDispatchDue(20);
        assertFalse(popped2.contains(dueRun));
    }
}
