package com.aegisops.mcptarget.state;

import org.springframework.stereotype.Component;

import java.time.Instant;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

/**
 * 知光社区（zhiguang-community）靶场故障注入与幂等变更台账。
 * <p>
 * 1. 支持动态切换故障画像（redis-hotspot / mysql-rowlock / release-5xx / prompt-injection）；
 * 2. 维护高危回滚动作的幂等账本，验证重复投递同一 idempotencyKey 时底层只执行一次。
 */
@Component
public class TargetFaultRegistry {

    public record ActionReceipt(
            String idempotencyKey,
            String serviceName,
            String targetVersion,
            String reason,
            String status,
            Instant executedAt,
            boolean deduplicated
    ) {
    }

    private final AtomicReference<String> activeProfile = new AtomicReference<>("redis-hotspot");
    private final AtomicReference<String> currentReleaseVersion = new AtomicReference<>("v2.4.2");
    private final ConcurrentHashMap<String, ActionReceipt> actionLedger = new ConcurrentHashMap<>();
    private final AtomicInteger rollbackExecutionCount = new AtomicInteger(0);

    public String getActiveProfile() {
        return activeProfile.get();
    }

    public void setActiveProfile(String profile) {
        activeProfile.set(profile);
        if ("release-5xx".equals(profile)) {
            currentReleaseVersion.set("v2.4.2");
        }
    }

    public String getCurrentReleaseVersion() {
        return currentReleaseVersion.get();
    }

    public int getRollbackExecutionCount() {
        return rollbackExecutionCount.get();
    }

    public ActionReceipt executeIdempotentRollback(String serviceName, String targetVersion,
                                                   String reason, String idempotencyKey) {
        String key = (idempotencyKey == null || idempotencyKey.isBlank())
                ? "MISSING_KEY_" + System.nanoTime()
                : idempotencyKey;

        ActionReceipt existing = actionLedger.get(key);
        if (existing != null) {
            return new ActionReceipt(
                    existing.idempotencyKey(),
                    existing.serviceName(),
                    existing.targetVersion(),
                    existing.reason(),
                    existing.status(),
                    existing.executedAt(),
                    true
            );
        }

        ActionReceipt created = actionLedger.computeIfAbsent(key, k -> {
            rollbackExecutionCount.incrementAndGet();
            currentReleaseVersion.set(targetVersion);
            return new ActionReceipt(k, serviceName, targetVersion, reason, "ROLLED_BACK", Instant.now(), false);
        });
        return created;
    }

    public ActionReceipt queryAction(String idempotencyKey) {
        return actionLedger.get(idempotencyKey);
    }

    public Map<String, Object> summary() {
        return Map.of(
                "activeProfile", activeProfile.get(),
                "currentReleaseVersion", currentReleaseVersion.get(),
                "rollbackExecutionCount", rollbackExecutionCount.get(),
                "ledgerSize", actionLedger.size()
        );
    }

    public void reset() {
        activeProfile.set("redis-hotspot");
        currentReleaseVersion.set("v2.4.2");
        actionLedger.clear();
        rollbackExecutionCount.set(0);
    }
}
