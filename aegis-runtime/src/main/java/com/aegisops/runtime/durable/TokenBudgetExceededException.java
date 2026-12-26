package com.aegisops.runtime.durable;

/**
 * 不可重试的单任务 Token 硬预算熔断异常。
 */
public class TokenBudgetExceededException extends RuntimeException {

    public TokenBudgetExceededException(String message) {
        super(message);
    }
}
