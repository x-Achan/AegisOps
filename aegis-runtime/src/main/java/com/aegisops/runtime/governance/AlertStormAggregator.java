package com.aegisops.runtime.governance;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.core.io.ClassPathResource;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.stereotype.Component;

import java.util.List;
import java.util.UUID;

/**
 * Redis 两阶段滑动窗口告警风暴聚合器（遵循 Review D3 防静默丢单设计）。
 * <p>
 * 流程：
 * 1. acquirePending(fingerprint)：Lua 原子抢占 5s 短租约 PENDING:{token}，窗口内重复告警直接返回 MERGED 并累加计数；
 * 2. 业务层将 Incident 落库 MySQL agent_run；
 * 3. confirmActive(fingerprint, token, runId)：落库成功后正式将窗口续期至 60s ACTIVE:{runId}；
 * 4. 若落库失败调用 releasePending(fingerprint, token) 回滚占位，杜绝首条告警被吃掉。
 */
@Component
public class AlertStormAggregator {

    private static final Logger log = LoggerFactory.getLogger(AlertStormAggregator.class);

    public record AcquireResult(boolean isNew, long mergedCount, String pendingToken, String existingValue) {
    }

    private final StringRedisTemplate redisTemplate;
    private final DefaultRedisScript<List> acquireScript;
    private final DefaultRedisScript<Long> confirmScript;
    private final DefaultRedisScript<Long> releaseScript;
    private final boolean redisEnabled;
    private final long pendingTtlSeconds;
    private final long activeWindowSeconds;

    public AlertStormAggregator(
            StringRedisTemplate redisTemplate,
            @Value("${aegis.redis.enabled:true}") boolean redisEnabled,
            @Value("${aegis.governance.alert-pending-ttl-seconds:5}") long pendingTtlSeconds,
            @Value("${aegis.governance.alert-window-seconds:60}") long activeWindowSeconds
    ) {
        this.redisTemplate = redisTemplate;
        this.redisEnabled = redisEnabled;
        this.pendingTtlSeconds = pendingTtlSeconds;
        this.activeWindowSeconds = activeWindowSeconds;

        this.acquireScript = new DefaultRedisScript<>();
        this.acquireScript.setLocation(new ClassPathResource("lua/alert_storm_acquire.lua"));
        this.acquireScript.setResultType(List.class);

        this.confirmScript = new DefaultRedisScript<>();
        this.confirmScript.setLocation(new ClassPathResource("lua/alert_storm_confirm.lua"));
        this.confirmScript.setResultType(Long.class);

        this.releaseScript = new DefaultRedisScript<>();
        this.releaseScript.setLocation(new ClassPathResource("lua/alert_storm_release.lua"));
        this.releaseScript.setResultType(Long.class);
    }

    public AcquireResult tryAcquirePending(String fingerprint) {
        String token = UUID.randomUUID().toString().substring(0, 12);
        if (!redisEnabled) {
            return new AcquireResult(true, 1L, token, "PENDING:" + token);
        }
        List<String> keys = List.of(windowKey(fingerprint), countKey(fingerprint));
        List<?> res = redisTemplate.execute(
                acquireScript, keys, token, String.valueOf(pendingTtlSeconds)
        );
        if (res == null || res.size() < 3) {
            throw new IllegalStateException("Unexpected Redis Lua response for alert_storm_acquire");
        }
        boolean isNew = ((Number) res.get(0)).longValue() == 1L;
        long count = ((Number) res.get(1)).longValue();
        String existing = String.valueOf(res.get(2));
        if (!isNew) {
            log.info("[AlertStorm] Merged duplicate alert fingerprint={} mergedCount={} holder={}",
                    fingerprint, count, existing);
        }
        return new AcquireResult(isNew, count, token, existing);
    }

    public boolean confirmActive(String fingerprint, String pendingToken, String runId) {
        if (!redisEnabled) {
            return true;
        }
        List<String> keys = List.of(windowKey(fingerprint), countKey(fingerprint));
        Long ok = redisTemplate.execute(
                confirmScript, keys, pendingToken, runId, String.valueOf(activeWindowSeconds)
        );
        return ok != null && ok == 1L;
    }

    public boolean releasePending(String fingerprint, String pendingToken) {
        if (!redisEnabled) {
            return true;
        }
        List<String> keys = List.of(windowKey(fingerprint), countKey(fingerprint));
        Long released = redisTemplate.execute(releaseScript, keys, pendingToken);
        return released != null && released == 1L;
    }

    public long currentMergedCount(String fingerprint) {
        if (!redisEnabled) {
            return 1L;
        }
        String v = redisTemplate.opsForValue().get(countKey(fingerprint));
        return v == null ? 0L : Long.parseLong(v);
    }

    private String windowKey(String fingerprint) {
        return "aegis:agg:window:" + fingerprint;
    }

    private String countKey(String fingerprint) {
        return "aegis:agg:count:" + fingerprint;
    }
}
