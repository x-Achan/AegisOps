package com.aegisops.runtime.async;

import com.aegisops.runtime.persistence.AgentRunRepository;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.core.io.ClassPathResource;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ThreadLocalRandom;

/**
 * 精确延迟重试调度器（Redis ZSet + Lua 原子弹出 -> 重新投递 Kafka 主消费 Topic）。
 * <p>
 * 解决 Review D8：相比在 Kafka 硬维护多级固定阶梯延迟 Topic，本组件支持任意毫秒的指数退避 + 随机 Jitter（防 429 惊群）。
 */
@Component
public class PreciseDelayScheduler {

    private static final Logger log = LoggerFactory.getLogger(PreciseDelayScheduler.class);
    private static final String DELAY_ZSET_KEY = "aegis:delay:dispatch";

    private final StringRedisTemplate redisTemplate;
    private final DefaultRedisScript<List> popDueScript;
    private final IncidentDispatchProducer dispatchProducer;
    private final AgentRunRepository runRepo;
    private final boolean redisEnabled;

    public PreciseDelayScheduler(
            StringRedisTemplate redisTemplate,
            IncidentDispatchProducer dispatchProducer,
            AgentRunRepository runRepo,
            @Value("${aegis.redis.enabled:true}") boolean redisEnabled
    ) {
        this.redisTemplate = redisTemplate;
        this.dispatchProducer = dispatchProducer;
        this.runRepo = runRepo;
        this.redisEnabled = redisEnabled;

        this.popDueScript = new DefaultRedisScript<>();
        this.popDueScript.setLocation(new ClassPathResource("lua/delay_queue_pop.lua"));
        this.popDueScript.setResultType(List.class);
    }

    /**
     * 计算带随机抖动（Full Jitter）的指数退避毫秒数，防止上游 429 限流恢复瞬间惊群打爆。
     */
    public long computeExponentialBackoffWithJitterMs(int attempt, long baseMs, long maxMs) {
        long exp = baseMs * (1L << Math.min(attempt, 10));
        long cap = Math.min(maxMs, exp);
        long jitter = ThreadLocalRandom.current().nextLong(0, Math.max(1L, cap / 2));
        return Math.max(baseMs, (cap / 2) + jitter);
    }

    public void scheduleDelayedDispatch(String runId, long delayMs) {
        long triggerEpochMs = Instant.now().toEpochMilli() + Math.max(0L, delayMs);
        if (!redisEnabled) {
            return;
        }
        redisTemplate.opsForZSet().add(DELAY_ZSET_KEY, runId, triggerEpochMs);
        log.info("[DelayScheduler] Scheduled run={} after {} ms (triggerAt={})", runId, delayMs, triggerEpochMs);
    }

    @Scheduled(fixedDelayString = "${aegis.runtime.delay-poll-interval-ms:1000}")
    public void scheduledPoll() {
        if (!redisEnabled) {
            return;
        }
        pollAndDispatchDue(50);
    }

    public List<String> pollAndDispatchDue(int batchLimit) {
        if (!redisEnabled) {
            return List.of();
        }
        long nowMs = Instant.now().toEpochMilli();
        List<?> raw = redisTemplate.execute(
                popDueScript,
                List.of(DELAY_ZSET_KEY),
                String.valueOf(nowMs),
                String.valueOf(batchLimit)
        );
        if (raw == null || raw.isEmpty()) {
            return List.of();
        }
        List<String> popped = new ArrayList<>(raw.size());
        for (Object item : raw) {
            String runId = String.valueOf(item);
            popped.add(runId);
            String key = runRepo.findById(runId).map(r -> r.incidentFingerprint()).orElse(runId);
            dispatchProducer.dispatch(key, runId);
        }
        return popped;
    }
}
