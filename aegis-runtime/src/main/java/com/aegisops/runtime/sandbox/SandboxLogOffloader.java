package com.aegisops.runtime.sandbox;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

/**
 * 大日志安全沙箱自动分流器（修复 P1-4：将 WarmSandboxPool 真正接入 HybridAgentEngine 主链路）。
 * <p>
 * 当初筛日志超过上下文安全阈值（默认 4000 字符）时：
 * - 若已启用 Docker 沙箱：通过内存 TAR 流把完整日志送入零信任沙箱跑 Python 聚合并只回传精炼 Top-10 统计摘要；
 * - 若未启用 Docker 沙箱：执行确定性截断并附带保护标记，确保绝不撑爆大模型 Context 窗口。
 */
@Component
public class SandboxLogOffloader {

    private static final Logger log = LoggerFactory.getLogger(SandboxLogOffloader.class);

    private static final String LOG_SUMMARY_PYTHON_SCRIPT = """
            import sys
            from collections import Counter
            path = sys.argv[1]
            with open(path, 'r', encoding='utf-8', errors='replace') as f:
                lines = [ln.strip() for ln in f if ln.strip()]
            counts = Counter(lines)
            print(f"SANDBOX_SUMMARY total_lines={len(lines)} unique_lines={len(counts)}")
            for line, cnt in counts.most_common(10):
                print(f"[{cnt}x] {line[:220]}")
            """;

    private final WarmSandboxPool sandboxPool;
    private final boolean dockerEnabled;
    private final int largeLogThresholdChars;
    private final long sandboxTimeoutMs;

    public SandboxLogOffloader(
            WarmSandboxPool sandboxPool,
            @Value("${aegis.sandbox.docker-enabled:false}") boolean dockerEnabled,
            @Value("${aegis.sandbox.large-log-threshold-chars:4000}") int largeLogThresholdChars,
            @Value("${aegis.sandbox.exec-timeout-ms:8000}") long sandboxTimeoutMs
    ) {
        this.sandboxPool = sandboxPool;
        this.dockerEnabled = dockerEnabled;
        this.largeLogThresholdChars = largeLogThresholdChars;
        this.sandboxTimeoutMs = sandboxTimeoutMs;
    }

    public String offloadIfOversized(String rawLogs) {
        if (rawLogs == null || rawLogs.length() <= largeLogThresholdChars) {
            return rawLogs;
        }
        if (dockerEnabled) {
            try {
                SandboxExecutionResult res = sandboxPool.executePythonAnalysis(
                        LOG_SUMMARY_PYTHON_SCRIPT, rawLogs, sandboxTimeoutMs
                );
                if (res.succeeded() && res.stdout() != null && !res.stdout().isBlank()) {
                    log.info("[SandboxOffload] Compressed oversized log {} -> {} chars via isolated sandbox",
                            rawLogs.length(), res.stdout().length());
                    return res.stdout();
                }
            } catch (Exception ex) {
                log.warn("[SandboxOffload] Sandbox offload failed ({}), falling back to safe truncation", ex.getMessage());
            }
        }
        return rawLogs.substring(0, largeLogThresholdChars)
                + "\n...[TRUNCATED_FOR_CONTEXT_PROTECTION originalChars=" + rawLogs.length() + "]";
    }
}
