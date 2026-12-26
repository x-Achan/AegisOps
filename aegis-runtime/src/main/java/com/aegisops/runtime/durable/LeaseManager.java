package com.aegisops.runtime.durable;

import com.aegisops.runtime.persistence.AgentRunRepository;
import jakarta.annotation.PreDestroy;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * 分布式租约管理器：负责原子抢占（递增 epoch Fencing Token）与后台心跳续期。
 */
@Component
public class LeaseManager {

    private static final Logger log = LoggerFactory.getLogger(LeaseManager.class);

    private final AgentRunRepository runRepository;
    private final String workerId;
    private final Duration leaseDuration;
    private final long renewIntervalMs;
    private final ScheduledExecutorService heartbeatScheduler;

    public LeaseManager(
            AgentRunRepository runRepository,
            @Value("${aegis.runtime.lease-duration-ms:15000}") long leaseDurationMs,
            @Value("${aegis.runtime.lease-renew-interval-ms:5000}") long renewIntervalMs
    ) {
        this.runRepository = runRepository;
        this.workerId = "worker-" + UUID.randomUUID().toString().substring(0, 8);
        this.leaseDuration = Duration.ofMillis(leaseDurationMs);
        this.renewIntervalMs = renewIntervalMs;
        this.heartbeatScheduler = Executors.newSingleThreadScheduledExecutor(r -> {
            Thread t = new Thread(r, "aegis-lease-heartbeat");
            t.setDaemon(true);
            return t;
        });
    }

    public String getWorkerId() {
        return workerId;
    }

    public Optional<LeaseHandle> tryClaim(String runId, long expectedEpoch) {
        return tryClaimAs(runId, expectedEpoch, workerId);
    }

    /**
     * 支持指定自定义 workerId 抢占租约（便于在并发测试中模拟多节点 Worker A / Worker B 脑裂争抢）。
     */
    public Optional<LeaseHandle> tryClaimAs(String runId, long expectedEpoch, String customWorkerId) {
        Optional<Long> claimedEpoch = runRepository.tryClaimLease(runId, expectedEpoch, customWorkerId, leaseDuration);
        if (claimedEpoch.isEmpty()) {
            return Optional.empty();
        }
        long epoch = claimedEpoch.get();
        AtomicBoolean active = new AtomicBoolean(true);
        ScheduledFuture<?> future = heartbeatScheduler.scheduleAtFixedRate(() -> {
            if (!active.get()) {
                return;
            }
            try {
                boolean renewed = runRepository.renewLease(runId, epoch, customWorkerId, leaseDuration);
                if (!renewed) {
                    active.set(false);
                }
            } catch (Exception ex) {
                log.warn("[LeaseManager] Heartbeat renew failed for run={} epoch={}: {}", runId, epoch, ex.getMessage());
            }
        }, renewIntervalMs, renewIntervalMs, TimeUnit.MILLISECONDS);

        return Optional.of(new LeaseHandle(runId, epoch, customWorkerId, active, future));
    }

    @PreDestroy
    public void shutdown() {
        heartbeatScheduler.shutdownNow();
    }

    public static final class LeaseHandle implements AutoCloseable {
        private final String runId;
        private final long epoch;
        private final String workerId;
        private final AtomicBoolean active;
        private final ScheduledFuture<?> heartbeatFuture;

        LeaseHandle(String runId, long epoch, String workerId, AtomicBoolean active, ScheduledFuture<?> heartbeatFuture) {
            this.runId = runId;
            this.epoch = epoch;
            this.workerId = workerId;
            this.active = active;
            this.heartbeatFuture = heartbeatFuture;
        }

        public String runId() {
            return runId;
        }

        public long epoch() {
            return epoch;
        }

        public String workerId() {
            return workerId;
        }

        @Override
        public void close() {
            active.set(false);
            heartbeatFuture.cancel(false);
        }
    }
}
