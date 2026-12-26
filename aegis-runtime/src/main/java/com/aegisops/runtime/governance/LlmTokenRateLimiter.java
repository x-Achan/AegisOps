package com.aegisops.runtime.governance;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.core.io.ClassPathResource;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.stereotype.Component;

import java.time.Instant;
import java.util.List;

/**
 * LLM 双阶段 TPM + RPM + 单任务 Token Budget 原子限流器（遵循 Review R3 设计）。
 * <p>
 * 1. reserve()：发请求前按预估 Token 原子预扣 RPM、TPM 与单任务 Budget，并写短 TTL 预扣存根；
 * 2. reconcile()：流式/同步响应拿到真实 usage 后执行幂等多退少补；
 * 3. syncRunBudgetFromDb()：定期按 MySQL agent_step_log 真实消耗对账修正，杜绝 Worker 崩溃导致预算泄漏。
 */
@Component
public class LlmTokenRateLimiter {

    private static final Logger log = LoggerFactory.getLogger(LlmTokenRateLimiter.class);

    public record ReserveDecision(
            boolean allowed,
            String reasonCode,
            long retryAfterMs,
            long currentTpm,
            long currentRunBudget,
            long minuteBucket
    ) {
    }

    public record ReconcileResult(boolean reconciled, long deltaTokens, long adjustedTpm, long adjustedBudget) {
    }

    private final StringRedisTemplate redisTemplate;
    private final DefaultRedisScript<List> reserveScript;
    private final DefaultRedisScript<List> reconcileScript;
    private final boolean redisEnabled;
    private final int defaultMaxRpm;
    private final int defaultMaxTpm;

    public LlmTokenRateLimiter(
            StringRedisTemplate redisTemplate,
            @Value("${aegis.redis.enabled:true}") boolean redisEnabled,
            @Value("${aegis.governance.max-rpm:120}") int defaultMaxRpm,
            @Value("${aegis.governance.max-tpm:100000}") int defaultMaxTpm
    ) {
        this.redisTemplate = redisTemplate;
        this.redisEnabled = redisEnabled;
        this.defaultMaxRpm = defaultMaxRpm;
        this.defaultMaxTpm = defaultMaxTpm;

        this.reserveScript = new DefaultRedisScript<>();
        this.reserveScript.setLocation(new ClassPathResource("lua/tpm_rpm_reserve.lua"));
        this.reserveScript.setResultType(List.class);

        this.reconcileScript = new DefaultRedisScript<>();
        this.reconcileScript.setLocation(new ClassPathResource("lua/tpm_rpm_reconcile.lua"));
        this.reconcileScript.setResultType(List.class);
    }

    public ReserveDecision reserve(String tenantKey, String runId, String stepKey, int estimatedTokens, int runBudget) {
        return reserve(tenantKey, runId, stepKey, estimatedTokens, defaultMaxRpm, defaultMaxTpm, runBudget);
    }

    public ReserveDecision reserve(
            String tenantKey, String runId, String stepKey,
            int estimatedTokens, int maxRpm, int maxTpm, int runBudget
    ) {
        long nowMs = Instant.now().toEpochMilli();
        long minuteBucket = nowMs / 60_000L;
        long retryAfterMs = Math.max(500L, ((minuteBucket + 1) * 60_000L) - nowMs);

        if (!redisEnabled) {
            return new ReserveDecision(true, "OK", 0L, estimatedTokens, estimatedTokens, minuteBucket);
        }

        List<String> keys = List.of(
                rpmKey(tenantKey, minuteBucket),
                tpmKey(tenantKey, minuteBucket),
                budgetKey(runId),
                reservationKey(runId, stepKey)
        );
        List<?> res = redisTemplate.execute(
                reserveScript, keys,
                String.valueOf(estimatedTokens),
                String.valueOf(maxRpm),
                String.valueOf(maxTpm),
                String.valueOf(runBudget),
                String.valueOf(retryAfterMs)
        );
        if (res == null || res.size() < 5) {
            throw new IllegalStateException("Unexpected Redis Lua response for tpm_rpm_reserve");
        }
        boolean allowed = ((Number) res.get(0)).longValue() == 1L;
        String reason = String.valueOf(res.get(1));
        long retryMs = ((Number) res.get(2)).longValue();
        long curTpm = ((Number) res.get(3)).longValue();
        long curBudget = ((Number) res.get(4)).longValue();

        if (!allowed) {
            log.warn("[RateLimiter] Throttled tenant={} run={} reason={} retryAfterMs={} curTpm={} curBudget={}",
                    tenantKey, runId, reason, retryMs, curTpm, curBudget);
        }
        return new ReserveDecision(allowed, reason, retryMs, curTpm, curBudget, minuteBucket);
    }

    public ReconcileResult reconcile(String tenantKey, String runId, String stepKey, long minuteBucket, int actualTokens) {
        if (!redisEnabled) {
            return new ReconcileResult(true, 0L, actualTokens, actualTokens);
        }
        List<String> keys = List.of(
                tpmKey(tenantKey, minuteBucket),
                budgetKey(runId),
                reservationKey(runId, stepKey)
        );
        List<?> res = redisTemplate.execute(reconcileScript, keys, String.valueOf(actualTokens));
        if (res == null || res.size() < 4) {
            throw new IllegalStateException("Unexpected Redis Lua response for tpm_rpm_reconcile");
        }
        return new ReconcileResult(
                ((Number) res.get(0)).longValue() == 1L,
                ((Number) res.get(1)).longValue(),
                ((Number) res.get(2)).longValue(),
                ((Number) res.get(3)).longValue()
        );
    }

    /**
     * Review R3 预算防泄漏对账：以 MySQL agent_step_log 真实累计消耗校准 Redis 中的任务预算键。
     */
    public void syncRunBudgetFromDb(String runId, int authoritativeTokensUsed) {
        if (!redisEnabled) {
            return;
        }
        redisTemplate.opsForValue().set(budgetKey(runId), String.valueOf(Math.max(0, authoritativeTokensUsed)),
                java.time.Duration.ofHours(24));
    }

    private String rpmKey(String tenant, long minuteBucket) {
        return "aegis:rl:rpm:" + tenant + ":" + minuteBucket;
    }

    private String tpmKey(String tenant, long minuteBucket) {
        return "aegis:rl:tpm:" + tenant + ":" + minuteBucket;
    }

    private String budgetKey(String runId) {
        return "aegis:rl:budget:" + runId;
    }

    private String reservationKey(String runId, String stepKey) {
        return "aegis:rl:res:" + runId + ":" + stepKey;
    }
}
