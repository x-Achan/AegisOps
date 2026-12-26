package com.aegisops.mockllm.chaos;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

/**
 * 混沌故障注入配置中心：支持在压测或集成测试期间动态开关 TTFT 延迟、429 限流率与畸形 JSON 注入。
 */
@Component
public class ChaosState {

    private final AtomicInteger ttftMs;
    private final AtomicInteger tpotMs;
    private final AtomicReference<Double> failRate429;
    private final AtomicReference<Double> malformedJsonRate;

    public ChaosState(
            @Value("${aegis.mock.default-ttft-ms:0}") int defaultTtftMs,
            @Value("${aegis.mock.default-tpot-ms:0}") int defaultTpotMs,
            @Value("${aegis.mock.default-fail-rate-429:0.0}") double defaultFailRate429
    ) {
        this.ttftMs = new AtomicInteger(defaultTtftMs);
        this.tpotMs = new AtomicInteger(defaultTpotMs);
        this.failRate429 = new AtomicReference<>(defaultFailRate429);
        this.malformedJsonRate = new AtomicReference<>(0.0);
    }

    public int getTtftMs() {
        return ttftMs.get();
    }

    public int getTpotMs() {
        return tpotMs.get();
    }

    public double getFailRate429() {
        return failRate429.get();
    }

    public double getMalformedJsonRate() {
        return malformedJsonRate.get();
    }

    public void update(Integer newTtftMs, Integer newTpotMs, Double newFailRate429, Double newMalformedJsonRate) {
        if (newTtftMs != null) {
            ttftMs.set(Math.max(0, newTtftMs));
        }
        if (newTpotMs != null) {
            tpotMs.set(Math.max(0, newTpotMs));
        }
        if (newFailRate429 != null) {
            failRate429.set(Math.max(0.0, Math.min(1.0, newFailRate429)));
        }
        if (newMalformedJsonRate != null) {
            malformedJsonRate.set(Math.max(0.0, Math.min(1.0, newMalformedJsonRate)));
        }
    }

    public void reset() {
        update(0, 0, 0.0, 0.0);
    }
}
