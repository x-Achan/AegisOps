package com.aegisops.runtime.durable;

import org.springframework.stereotype.Component;

import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

/**
 * 确定性崩溃故障注入钩子（生产默认全空、零开销；仅在混沌/集成测试中按需激活）。
 * <p>
 * 支持在关键分布式边界点精确模拟 Worker 进程强杀（kill -9）：
 * - AFTER_TRIAGE_METRICS: 并行初筛完第 1 路后崩溃（验证子分支级增量 Replay）
 * - AFTER_TURN0_TOOL: Turn 0 LLM + 只读 MCP 完成后崩溃（验证零重复 LLM 扣费）
 * - WRITE_AHEAD_AFTER_MCP_BEFORE_COMMIT: 调用完高危回滚 MCP 后、落库 SUCCEEDED 前崩溃（验证 R1 崩溃窗口零双回滚）
 */
@Component
public class CrashFaultInjector {

    public static class SimulatedWorkerCrashException extends RuntimeException {
        private final String checkpointName;

        public SimulatedWorkerCrashException(String checkpointName) {
            super("Simulated worker crash (kill -9) at point: " + checkpointName);
            this.checkpointName = checkpointName;
        }

        public String getCheckpointName() {
            return checkpointName;
        }
    }

    private final Set<String> armedPoints = ConcurrentHashMap.newKeySet();

    /** 武装一次性崩溃点：命中一次后自动卸载，确保恢复重跑时正常推进。 */
    public void armOnce(String pointName) {
        armedPoints.add(pointName);
    }

    public void maybeCrash(String pointName) {
        if (armedPoints.remove(pointName)) {
            throw new SimulatedWorkerCrashException(pointName);
        }
    }

    public void clearAll() {
        armedPoints.clear();
    }
}
