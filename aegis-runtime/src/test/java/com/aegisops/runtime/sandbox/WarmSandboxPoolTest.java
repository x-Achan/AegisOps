package com.aegisops.runtime.sandbox;

import org.apache.commons.compress.archivers.tar.TarArchiveEntry;
import org.apache.commons.compress.archivers.tar.TarArchiveInputStream;
import org.junit.jupiter.api.Test;

import java.io.ByteArrayInputStream;
import java.nio.charset.StandardCharsets;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Docker 零宿主机挂载预热安全沙箱池验证测试：
 * 1. 验证 SandboxSpec 强制开启 --network=none, --read-only, --pids-limit=64, --cap-drop=ALL, non-root；
 * 2. 验证内存 TAR 流打包 analyze.py + input.log（零宿主机 Bind Mount）；
 * 3. 验证 ArrayBlockingQueue 预热池命中 + 用完即毁（零跨任务污染）+ 异步补池。
 */
class WarmSandboxPoolTest {

    @Test
    void shouldEnforceHardenedSecurityDefaultsAndZeroHostBindMountTar() throws Exception {
        SandboxSpec spec = SandboxSpec.hardenedDefault();
        assertEquals("none", spec.networkMode());
        assertTrue(spec.readonlyRootfs());
        assertEquals(64L, spec.pidsLimit());
        assertTrue(spec.dropAllCapabilities());
        assertEquals("65534:65534", spec.user());
        assertTrue(spec.tmpfsOptions().contains("size=64m"));

        byte[] tar = TarArchiveBuilder.buildFromTextFiles(Map.of(
                "analyze.py", "print('ok')",
                "input.log", "ERROR line 1\nERROR line 2"
        ));

        Map<String, String> extracted = new HashMap<>();
        try (TarArchiveInputStream tis = new TarArchiveInputStream(new ByteArrayInputStream(tar))) {
            TarArchiveEntry entry;
            while ((entry = tis.getNextEntry()) != null) {
                extracted.put(entry.getName(), new String(tis.readAllBytes(), StandardCharsets.UTF_8));
            }
        }
        assertEquals("print('ok')", extracted.get("analyze.py"));
        assertEquals("ERROR line 1\nERROR line 2", extracted.get("input.log"));
    }

    @Test
    void shouldUseWarmPoolDestroyAfterEachRunAndReplenishAsync() throws Exception {
        FakeContainerRuntime fakeRuntime = new FakeContainerRuntime();
        WarmSandboxPool pool = new WarmSandboxPool(fakeRuntime, SandboxSpec.hardenedDefault(), 2, 2);
        try {
            assertEquals(2, pool.prewarm(2));
            assertEquals(2, pool.currentWarmPoolSize());

            SandboxExecutionResult r1 = pool.executePythonAnalysis("print('top5')", "log-data-A", 5000);
            assertTrue(r1.succeeded());
            assertTrue(r1.stdout().contains("log-data-A"));
            assertEquals(1, pool.getWarmHitCount());
            assertEquals(1, pool.getDestroyedCount());
            assertTrue(fakeRuntime.destroyedIds.contains(r1.containerId()), "Used container MUST be destroyed immediately");

            // 等待异步补池线程补齐预热队列
            long deadline = System.currentTimeMillis() + 3000;
            while (pool.currentWarmPoolSize() < 2 && System.currentTimeMillis() < deadline) {
                Thread.sleep(30);
            }
            assertEquals(2, pool.currentWarmPoolSize(), "Warm pool should replenish asynchronously back to capacity");

            SandboxExecutionResult r2 = pool.executePythonAnalysis("print('top5')", "log-data-B", 5000);
            assertNotEquals(r1.containerId(), r2.containerId(), "Different runs must never share a container");
            assertEquals(2, pool.getWarmHitCount());
            assertEquals(2, pool.getDestroyedCount());
        } finally {
            pool.shutdown();
        }
    }

    @Test
    void shouldOffloadOversizedLogViaSandboxAndFallbackWhenDisabled() {
        FakeContainerRuntime fakeRuntime = new FakeContainerRuntime();
        WarmSandboxPool pool = new WarmSandboxPool(fakeRuntime, SandboxSpec.hardenedDefault(), 1, 2);
        try {
            String hugeLog = "ERROR OutOfMemoryError ".repeat(30); // > 100 chars

            SandboxLogOffloader enabledOffloader = new SandboxLogOffloader(pool, true, 100, 3000);
            String offloaded = enabledOffloader.offloadIfOversized(hugeLog);
            assertTrue(offloaded.startsWith("ANALYZED:"), "Oversized log should be offloaded into sandbox");
            assertEquals(1, pool.getDestroyedCount());

            SandboxLogOffloader disabledOffloader = new SandboxLogOffloader(pool, false, 100, 3000);
            String truncated = disabledOffloader.offloadIfOversized(hugeLog);
            assertTrue(truncated.contains("[TRUNCATED_FOR_CONTEXT_PROTECTION"));
        } finally {
            pool.shutdown();
        }
    }

    private static final class FakeContainerRuntime implements ContainerRuntime {
        private final AtomicInteger seq = new AtomicInteger(0);
        private final ConcurrentHashMap<String, byte[]> uploadedTars = new ConcurrentHashMap<>();
        private final Set<String> destroyedIds = ConcurrentHashMap.newKeySet();

        @Override
        public String createAndStartWarmContainer(SandboxSpec spec) {
            return "sandbox-ctr-" + seq.incrementAndGet();
        }

        @Override
        public void uploadTarToTmp(String containerId, byte[] tarBytes) {
            uploadedTars.put(containerId, tarBytes);
        }

        @Override
        public SandboxExecutionResult execCommand(String containerId, String[] cmd, long timeoutMs, int maxOutputBytes) {
            byte[] tar = uploadedTars.get(containerId);
            String payload = tar != null ? new String(tar, StandardCharsets.UTF_8) : "";
            return new SandboxExecutionResult(true, 0, "ANALYZED:" + payload, "", false, false, 12L, containerId);
        }

        @Override
        public void forceRemoveContainer(String containerId) {
            destroyedIds.add(containerId);
            uploadedTars.remove(containerId);
        }
    }
}
