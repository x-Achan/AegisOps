package com.aegisops.runtime.durable;

/**
 * 脑裂防写异常（Fencing Token 校验失败）。
 * <p>
 * 当 Worker A 因 Full GC 或网络抖动导致租约过期、任务被 Worker B 抢占（epoch + 1）后，
 * Worker A 苏醒继续尝试写入状态或 Checkpoint 时，MySQL CAS 校验失败抛出此异常，强制旧 Worker 立即自毁止损。
 */
public class StaleEpochException extends RuntimeException {

    private final String runId;
    private final long staleEpoch;

    public StaleEpochException(String runId, long staleEpoch, String operation) {
        super("Stale epoch [" + staleEpoch + "] rejected for run [" + runId + "] during " + operation
                + " (another worker has reclaimed the lease)");
        this.runId = runId;
        this.staleEpoch = staleEpoch;
    }

    public String getRunId() {
        return runId;
    }

    public long getStaleEpoch() {
        return staleEpoch;
    }
}
