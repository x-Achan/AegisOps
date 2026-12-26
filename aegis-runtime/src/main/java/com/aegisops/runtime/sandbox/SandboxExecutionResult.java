package com.aegisops.runtime.sandbox;

public record SandboxExecutionResult(
        boolean succeeded,
        int exitCode,
        String stdout,
        String stderr,
        boolean timedOut,
        boolean outputTruncated,
        long durationMs,
        String containerId
) {
}
