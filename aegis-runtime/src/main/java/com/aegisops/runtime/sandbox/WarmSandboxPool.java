package com.aegisops.runtime.sandbox;

import jakarta.annotation.PreDestroy;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Docker 预热安全沙箱池（遵循 Review R4 + D5 + D6）：
 * 1. 基于 JUC ArrayBlockingQueue 维护预热容器池，借用执行省去冷启动开销；
 * 2. 严格“用完即毁（One-Shot Destroy）”杜绝跨任务污染，并通过有界平台线程池异步补池；
 * 3. 通过内存 TAR 流上传脚本与日志到 /tmp (tmpfs)，全程零宿主机 Bind Mount。
 */
@Component
public class WarmSandboxPool {

    private static final Logger log = LoggerFactory.getLogger(WarmSandboxPool.class);

    private final ContainerRuntime runtime;
    private final SandboxSpec spec;
    private final ArrayBlockingQueue<String> warmQueue;
    private final ExecutorService replenishExecutor;
    private final Semaphore sandboxBulkhead;
    private final AtomicInteger destroyedCount = new AtomicInteger(0);
    private final AtomicInteger warmHitCount = new AtomicInteger(0);

    @Autowired
    public WarmSandboxPool(
            ContainerRuntime runtime,
            @Value("${aegis.sandbox.pool-size:3}") int poolSize,
            @Value("${aegis.sandbox.max-concurrent:4}") int maxConcurrent
    ) {
        this(runtime, SandboxSpec.hardenedDefault(), poolSize, maxConcurrent);
    }

    public WarmSandboxPool(ContainerRuntime runtime, SandboxSpec spec, int poolSize, int maxConcurrent) {
        this.runtime = runtime;
        this.spec = spec;
        this.warmQueue = new ArrayBlockingQueue<>(Math.max(1, poolSize));
        this.sandboxBulkhead = new Semaphore(Math.max(1, maxConcurrent), true);
        // 有界平台线程池负责补池，避免宿主机创建容器风暴
        this.replenishExecutor = new ThreadPoolExecutor(
                1, 2, 30L, TimeUnit.SECONDS,
                new ArrayBlockingQueue<>(Math.max(4, poolSize * 2)),
                r -> {
                    Thread t = new Thread(r, "aegis-sandbox-replenish");
                    t.setDaemon(true);
                    return t;
                },
                new ThreadPoolExecutor.DiscardPolicy()
        );
    }

    /**
     * 预热指定数量容器进入 ArrayBlockingQueue。
     */
    public int prewarm(int count) {
        int created = 0;
        for (int i = 0; i < count && warmQueue.remainingCapacity() > 0; i++) {
            String cid = runtime.createAndStartWarmContainer(spec);
            if (warmQueue.offer(cid)) {
                created++;
            } else {
                runtime.forceRemoveContainer(cid);
            }
        }
        return created;
    }

    /**
     * 在零信任沙箱中执行日志分析脚本（自动打包内存 TAR -> 借用容器 -> 硬超时执行 -> 强制销毁 -> 异步补池）。
     */
    public SandboxExecutionResult executePythonAnalysis(String pythonScript, String logPayload, long timeoutMs) {
        acquireBulkhead();
        String containerId = null;
        try {
            Map<String, String> files = new LinkedHashMap<>();
            files.put("analyze.py", pythonScript);
            files.put("input.log", logPayload != null ? logPayload : "");
            byte[] tarBytes = TarArchiveBuilder.buildFromTextFiles(files);

            containerId = warmQueue.poll();
            if (containerId != null) {
                warmHitCount.incrementAndGet();
            } else {
                containerId = runtime.createAndStartWarmContainer(spec);
            }

            runtime.uploadTarToTmp(containerId, tarBytes);
            return runtime.execCommand(
                    containerId,
                    new String[]{"python3", "/tmp/analyze.py", "/tmp/input.log"},
                    timeoutMs,
                    spec.maxOutputBytes()
            );
        } finally {
            if (containerId != null) {
                // 用完即毁，杜绝任何跨任务状态残留或逃逸持久化
                runtime.forceRemoveContainer(containerId);
                destroyedCount.incrementAndGet();
                replenishAsync();
            }
            sandboxBulkhead.release();
        }
    }

    private void replenishAsync() {
        replenishExecutor.execute(() -> {
            if (warmQueue.remainingCapacity() <= 0) {
                return;
            }
            try {
                String cid = runtime.createAndStartWarmContainer(spec);
                if (!warmQueue.offer(cid)) {
                    runtime.forceRemoveContainer(cid);
                }
            } catch (Exception ex) {
                log.debug("[WarmSandboxPool] Async replenish skipped: {}", ex.getMessage());
            }
        });
    }

    private void acquireBulkhead() {
        try {
            if (!sandboxBulkhead.tryAcquire(5, TimeUnit.SECONDS)) {
                throw new IllegalStateException("Sandbox concurrency bulkhead saturated");
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Interrupted while waiting for sandbox permit", e);
        }
    }

    public int currentWarmPoolSize() {
        return warmQueue.size();
    }

    public int getWarmHitCount() {
        return warmHitCount.get();
    }

    public int getDestroyedCount() {
        return destroyedCount.get();
    }

    public SandboxSpec getSpec() {
        return spec;
    }

    @PreDestroy
    public void shutdown() {
        replenishExecutor.shutdownNow();
        String cid;
        while ((cid = warmQueue.poll()) != null) {
            runtime.forceRemoveContainer(cid);
        }
    }
}
