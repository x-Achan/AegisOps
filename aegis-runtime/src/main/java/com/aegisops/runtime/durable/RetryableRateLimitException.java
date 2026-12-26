package com.aegisops.runtime.durable;

/**
 * 可重试的限流异常（TPM_EXCEEDED / RPM_EXCEEDED / 上游 HTTP 429）。
 * <p>
 * 引擎捕获后不将任务判死 FAILED，而是释放租约写入 next_trigger_at 并投递 PreciseDelayScheduler 延迟重试。
 */
public class RetryableRateLimitException extends RuntimeException {

    private final String reasonCode;
    private final long retryAfterMs;

    public RetryableRateLimitException(String reasonCode, long retryAfterMs) {
        super("Retryable rate limit hit [" + reasonCode + "], retryAfterMs=" + retryAfterMs);
        this.reasonCode = reasonCode;
        this.retryAfterMs = retryAfterMs;
    }

    public String getReasonCode() {
        return reasonCode;
    }

    public long getRetryAfterMs() {
        return retryAfterMs;
    }
}
