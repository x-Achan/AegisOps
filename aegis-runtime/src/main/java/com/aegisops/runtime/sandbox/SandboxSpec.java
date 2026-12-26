package com.aegisops.runtime.sandbox;

/**
 * 零信任 Docker 沙箱硬隔离规格（Review R4 + D6）：
 * --network=none, --read-only, /tmp 64MB tmpfs, --pids-limit=64, --memory=256m, --cpus=0.5, --cap-drop=ALL, non-root
 */
public record SandboxSpec(
        String image,
        String networkMode,
        boolean readonlyRootfs,
        String tmpfsOptions,
        long pidsLimit,
        long memoryBytes,
        long nanoCpus,
        boolean dropAllCapabilities,
        String user,
        int maxOutputBytes
) {
    public static SandboxSpec hardenedDefault() {
        return new SandboxSpec(
                "python:3.12-alpine",
                "none",
                true,
                "rw,nosuid,size=64m",
                64L,
                256L * 1024 * 1024,
                500_000_000L,
                true,
                "65534:65534",
                8192
        );
    }
}
