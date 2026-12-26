# 03C - JDK 21 虚拟线程、Pinning 防护、双层舱壁与并发超时降级源码精讲

> **所属卷**：第二卷 · 自研 Agent 大脑、JDK 21 并发与安全护轨  
> **阅读难度**：★★★☆☆（Java 高并发核心亮点，面试必问 12.86× 吞吐与 -83.1% 降级）  
> **前置阅读**：[03B-HybridAgentEngine核心源码787行逐段精读.md](./03B-HybridAgentEngine核心源码787行逐段精读.md)

---

## 本课源码定位导航表

| 涉及文件（相对仓库根目录） | 核心类 | 关键方法 | 起止行号 |
| :--- | :--- | :--- | :---: |
| `aegis-runtime/src/main/java/com/aegisops/runtime/config/RuntimeExecutorConfig.java` | 分层并发与双舱壁配置 | `ioVirtualExecutor` / `ioConcurrencySemaphore` / `dispatchConcurrencySemaphore` | L1–L38 |
| `aegis-runtime/src/main/java/com/aegisops/runtime/engine/HybridAgentEngine.java` | 并行扇出与背压 | `executeTriageBranchDurableAsync()` / `acquirePermit()` | L454–L471, L526–L538 |
| `aegis-runtime/src/test/java/com/aegisops/runtime/benchmark/BenchmarkAndChaosSuiteTest.java` | 基准压测 | `exp1`（虚拟线程对比）与 `exp3`（慢工具超时降级） | L171–L280, L436–L490 |

---

## 一、零基础通识课：把 JDK 21 虚拟线程的底层原理讲透

### 1.1 为什么传统的 `ThreadPoolExecutor` 在 AI Agent 面前会瞬间瘫痪？

在《知光社区》里，一个接口查 Redis+MySQL 只要 **20ms**，1 个线程每秒能处理 50 个请求，16 个线程就能扛 800 QPS。
但在 AI Agent 里，调一次 DeepSeek / GPT 接口光等待网络回包就要 **5,000ms（5 秒）**！
- **平台线程（Platform Thread）是 1:1 映射操作系统内核线程的**：每条线程默认占用约 **1MB 栈内存**，创建和切换要陷入内核态。你不敢随便开 5000 个平台线程（光栈内存就吃掉 5GB，OS 调度器也会疯狂上下文切换抖动）。
- 于是当 200 个告警同时进来、每条要等 5 秒 LLM 时，固定 16 线程池里 16 条线程全部卡在 `SocketInputStream.read()` 上发呆，剩下 184 个请求只能干排长队——**CPU 利用率只有 2%，接口却已经雪崩超时了！**

### 1.2 JDK 21 虚拟线程（Project Loom）到底是怎么工作的？

虚拟线程把“线程”解耦成了两层（**M:N 调度模型**）：
- **载体线程（Carrier Thread）**：JVM 内部维护的一个小型 `ForkJoinPool` 平台线程池（默认线程数 = CPU 核心数，比如 8 核就是 8 条 OS 线程）；
- **虚拟线程（Virtual Thread）**：纯粹由 JVM 管理的轻量级 Java 对象（初始栈只需几 KB，本质是一个 **`Continuation` 协程栈帧**），一台普通机器轻松创建几十万个！

**最核心的魔法——`mount`（挂载）与 `unmount`（卸载）**：
```text
[时间 t=0ms] 虚拟线程 VT-1 挂载 (mount) 到载体线程 Carrier-1 上，发起 HTTP 请求调用 DeepSeek...
[时间 t=1ms] VT-1 遇到 Socket 阻塞等待回包！
             ★ JVM 自动触发 unmount：把 VT-1 的栈帧快照保存到 Java 堆内存，立刻把 Carrier-1 释放出来！
[时间 t=1ms] Carrier-1 毫秒级挂载 (mount) VT-2 发起第二个 DeepSeek 请求 -> 遇到阻塞 -> unmount -> 切 VT-3...
             ... 150ms 后，200 个网络回包陆续到达网卡 ...
[时间 t=151ms] epoll 通知 JVM：VT-1 有数据了！JVM 把 VT-1 重新 mount 到任意空闲 Carrier 上继续执行后面的 Java 代码！
```
**结论**：用你最熟悉的同步阻塞代码写法（`chatModel.call(prompt)`），不需要写痛苦反人类的 WebFlux 回调地狱，JVM 底层自动帮你跑出了 Netty/Reactor 级别的超高 I/O 并发！

### 1.3 两个必须牢记的“虚拟线程死穴”

1. **死穴 1：Pinning（载体线程钉住）**
   - 在 JDK 21 中，一旦虚拟线程进入 **`synchronized` 代码块或方法**，并在锁内部发生了阻塞 I/O（或者竞争锁阻塞），由于 Monitor 锁底层绑定在操作系统线程上，JVM **无法把该虚拟线程 unmount**！结果宝贵的 Carrier Thread 就被死死钉住了！如果 8 个 Carrier Thread 全被 `synchronized` 钉住，整个 JVM 里其余 10,000 个虚拟线程全部卡死！
   - **AegisOps 铁律**：全仓 `aegis-*/src/main` 静态审计 **0 个 `synchronized` 代码块**，一律使用 JDK 21 已改造为虚拟线程友好的 **`ReentrantLock`** 和 **`Semaphore`**！
2. **死穴 2：不要池化虚拟线程，永远用 `Semaphore` 做并发限流（舱壁模式）**
   - 千万不要写 `Executors.newFixedThreadPool(16)` 去“池化”虚拟线程——虚拟线程像 `String` 对象一样廉价，用完即丢（`Executors.newVirtualThreadPerTaskExecutor()` 每任务新建一个）；
   - 要限制对下游 MySQL / LLM 的并发冲击，必须使用 **`Semaphore` 信号量舱壁（Bulkhead）**！

---

## 二、完整源码逐行精读

### 2.1 三件套执行器与双层舱壁：`RuntimeExecutorConfig.java`（L17–L38）

```java
@Configuration
public class RuntimeExecutorConfig {

    // ① 全局单例虚拟线程执行器：每个 submit() 自动创建一个全新虚拟线程，零池化复用
    //    destroyMethod = "close" 保证 Spring 优雅停机时有序等待在途虚拟线程收尾
    @Bean(name = "ioVirtualExecutor", destroyMethod = "close")
    public ExecutorService ioVirtualExecutor() {
        return Executors.newVirtualThreadPerTaskExecutor();
    }

    // ② 出口 I/O 舱壁：限制单节点同时发往 LLM + MCP 的在途外部请求上限（默认 64）
    //    ★ 注意第二个参数 true（公平模式 Fair Semaphore）：
    //       高并发持续满载时按 FIFO 队列顺序唤醒，防止某些倒霉的告警任务长期抢不到许可“饿死”！
    @Bean(name = "ioConcurrencySemaphore")
    public Semaphore ioConcurrencySemaphore(
            @Value("${aegis.runtime.max-concurrent-io-calls:64}") int maxConcurrentIoCalls
    ) {
        return new Semaphore(maxConcurrentIoCalls, true);
    }

    // ③ 入口任务舱壁：限制 Kafka Claim & Hand-off 同时在途的 Agent 任务总数（默认 32）
    //    ★ 为什么要和上面的 64 拆开？
    //       因为 1 个 Agent 在初筛阶段会扇出 2 路 MCP（占 2 个 I/O 许可），同时还会频繁读写 MySQL（HikariCP=20）。
    //       如果只限制出口 64 而不限入口任务数，突发 3000 条 Kafka 消息会瞬间拉起 3000 个虚拟线程一起冲向 MySQL 抢租约，
    //       直接把 20 条数据库连接打爆！拆成 32 入口 + 64 出口，完美守住数据库连接池与外调网关两道大门！
    @Bean(name = "dispatchConcurrencySemaphore")
    public Semaphore dispatchConcurrencySemaphore(
            @Value("${aegis.runtime.max-concurrent-dispatches:32}") int maxConcurrentDispatches
    ) {
        return new Semaphore(maxConcurrentDispatches, true);
    }
}
```

---

### 2.2 并发扇出、超时降级与脑裂透传：`executeTriageBranchDurableAsync()`（L454–L471）

```java
private CompletableFuture<String> executeTriageBranchDurableAsync(
        String runId, long epoch, int stepSeq, String subKey, String toolName, String argsJson
) {
    // ① ★ 显式传入第二个参数 ioVirtualExecutor！
    //    删掉第二个参数会怎样？CompletableFuture 默认丢进全局 ForkJoinPool.commonPool()（仅 CPU 核数-1 条平台线程），
    //    阻塞 HTTP 请求几秒内就会把全 JVM 的并行流和定时任务彻底卡死！
    return CompletableFuture.supplyAsync(() -> {
        WriteAheadStepExecutor.StepOutcome<String> outcome = stepExecutor.executeReadToolDurable(
                runId, epoch, stepSeq, subKey, toolName, argsJson,
                () -> invokeToolWithBackpressure(toolName, argsJson) // 内部自动 acquirePermit() / finally release()
        );
        return outcome.value();
    }, ioVirtualExecutor)
            // ② ★ Java 9+ 内置非阻塞超时：单路超过 3000ms（压测中 250ms）自动以 TimeoutException 结束该 Future！
            //    彻底打破“4 路健康 80ms + 1 路故障 1200ms 被拖死到 1200ms”的木桶效应！
            .orTimeout(triageToolTimeoutMs, TimeUnit.MILLISECONDS)
            // ③ ★ 异常兜底降级（内藏全书最隐蔽的一个分布式神级细节！）
            .exceptionally(ex -> {
                // CompletableFuture 会把内部异常包一层 CompletionException，必须先剥出真实 cause！
                Throwable cause = ex.getCause() != null ? ex.getCause() : ex;
                if (cause instanceof StaleEpochException stale) {
                    // ④ ★ 绝不能把脑裂异常当成“工具超时”吞掉！
                    //    如果当前节点已经失去租约（epoch 过期），必须原样重新抛出，立刻终止整个过期节点的后续执行！
                    throw stale;
                }
                // ⑤ 普通超时/网络抖动 -> 返回结构化降级 JSON，大模型看到 degraded=true 后仍可基于另一路健康证据继续排障！
                return "{\"degraded\":true,\"tool\":\"" + toolName + "\",\"reason\":\"" + sanitize(cause.getMessage()) + "\"}";
            });
}
```

再看 `acquirePermit()`（`HybridAgentEngine.java:526-535`）：
```java
private void acquirePermit() {
    try {
        // ★ 用带超时的 tryAcquire(5s) 而非无超时 acquire()！
        //   防止下游彻底死锁时，上游虚拟线程无限积压在等待队列里耗尽内存（快速失败保护系统边界）。
        if (!ioSemaphore.tryAcquire(5, TimeUnit.SECONDS)) {
            throw new IllegalStateException("I/O concurrency bulkhead saturated");
        }
    } catch (InterruptedException e) {
        Thread.currentThread().interrupt(); // 恢复线程中断标记（Java 并发铁律！）
        throw new IllegalStateException("Interrupted while waiting for I/O permit", e);
    }
}
```

---

### 2.3 压测源码与我们亲手踩过的真实虚拟线程大坑（`BenchmarkAndChaosSuiteTest.java`）

#### ① `Exp-1`：200 并发 150ms TTFT 对照（L171–L196）
- 基线 `Executors.newFixedThreadPool(16)`：200 个请求排队跑完耗时 **`2032 ms`**，吞吐 **`98.4 req/s`**；
- 实验组 `Executors.newVirtualThreadPerTaskExecutor()` + `Semaphore(200)`：200 个请求同时挂起等待回包，总耗时 **`158 ms`**，吞吐 **`1265.8 req/s`**（**+12.86× 加速比**）！

#### ② `Exp-3`：5 路工具（1 路 1200ms 慢故障）超时降级与 `try-with-resources` 真实踩坑（L243–L280）
```java
// ✅ 正确写法（BenchmarkAndChaosSuiteTest.java:250）：虚拟线程执行器放在循环外长生命周期复用！
try (ExecutorService vExec = Executors.newVirtualThreadPerTaskExecutor()) {
    for (int r = 0; r < rounds; r++) {
        long p0 = System.nanoTime();
        List<CompletableFuture<String>> tasks = new ArrayList<>();
        for (int i = 0; i < latencies.length; i++) { // {80, 90, 85, 95, 1200}
            long delay = latencies[i];
            int idx = i;
            tasks.add(CompletableFuture.supplyAsync(() -> {
                sleepQuietly(delay);
                return "tool-" + idx + "-ok";
            }, vExec).orTimeout(250, TimeUnit.MILLISECONDS)
                    .exceptionally(ex -> "tool-" + idx + "-degraded"));
        }
        CompletableFuture.allOf(tasks.toArray(new CompletableFuture[0])).join();
        parallelTimes.add(TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - p0)); // 精确测得 265ms！
    }
}
```
> **亲踩坑复盘**：如果你把 `try (ExecutorService vExec = ...)` 写进 `for` 循环内部，虽然 `CompletableFuture.allOf().join()` 在 **250ms** 就返回了，但紧接着退出 `try` 块时会隐式调用 `vExec.close()`——而 JDK 21 `ExecutorService.close()` 的源码实现是 **`awaitTermination()` 死等所有已提交任务彻底跑完**！于是主线程硬生生又多等了 950ms 陪那个早就被放弃的 1200ms 慢任务跑完！**这在生产里是极易踩中的隐蔽杀手：永远把虚拟线程执行器做成 Spring 全局单例 Bean！**

---

## 三、小白看源码必卡 5 问（FAQ）

1. **Q：为什么虚拟线程这么强，我们在 `WarmSandboxPool.java:46` 里给 Docker 异步补池却用了传统 `ThreadPoolExecutor(1, 2)` 而不是虚拟线程？**  
   **A**：问到点子上了！补池任务只需要后台 1~2 个线程慢慢建容器，并且我们希望池满时用 `ArrayBlockingQueue` + **`DiscardPolicy`** 自动丢弃多余补池请求，避免宿主机并发创建几十个 Docker 容器引发宿主机 CPU/IO 风暴！**虚拟线程不是万能银弹：高 I/O 扇出用虚拟线程，需要固定有界队列丢弃策略的后台慢任务依然适合有界 `ThreadPoolExecutor`！**

2. **Q：我在 `BenchmarkAndChaosSuiteTest.java:437` 看到 `Collections.synchronizedList(...)`，不是说全仓零 `synchronized` 吗？**  
   **A**：注意看路径！全仓零 `synchronized` 审计针对的是**生产主代码 `aegis-*/src/main`**（已通过静态扫描确认严格为 0）。测试工具方法 `runConcurrentIoBatch` 中 `synchronizedList.add()` 只是纯内存纳秒级追加（不含任何阻塞 I/O），不会引发 I/O Pinning。

3. **Q：公平信号量 `new Semaphore(64, true)` 比非公平模式慢吗？为什么这里选公平模式？**  
   **A**：在纯 CPU 纳秒级竞争场景下非公平锁吞吐更高；但在我们的场景里，每次拿到许可后要跑 **100ms ~ 5000ms 的网络 I/O**，信号量本身几微秒的排队开销完全可以忽略不计，而公平模式能保证高负载下不会有某条 P0 告警被插队饿死超过 5 秒超时阈值！

4. **Q：`CompletableFuture.allOf(metricsFuture, logsFuture).join()` 之后，为什么还要再写 `metricsFuture.join()` 和 `logsFuture.join()`？**  
   **A**：因为 `CompletableFuture.allOf(...)` 的返回类型是 `CompletableFuture<Void>`，它只负责等所有任务都结束，不聚合返回值；等它返回后，再调用单个 Future 的 `.join()` 此时结果已经就绪，O(1) 零阻塞直接取出字符串！

5. **Q：怎么在 JVM 运行时确认我们的代码真的没有发生虚拟线程 Pinning？**  
   **A**：JDK 21 提供了官方诊断参数：启动 JVM 时加上 **`-Djdk.tracePinnedThreads=full`**（或 `short`），只要运行时有任何虚拟线程在 `synchronized` 内阻塞钉住了载体线程，JVM 就会立刻在控制台打印完整堆栈告警！面试被问“怎么排查 Pinning”报出这个参数直接加分！

---

## 四、IDEA 逐行 Debug 作业 + 面试升华

### 动手 Debug 实操
1. 在 `HybridAgentEngine.java:460`（虚拟线程内部）打断点，Debug 运行 `HybridAgentEngineIntegrationTest#shouldDiagnoseRedisHotspotEndToEnd()`；
2. 停住后打开 Evaluate Expression，依次执行：
   - `Thread.currentThread().isVirtual()` → 预期看到 **`true`**；
   - `ioSemaphore.availablePermits()` → 观察并发调用工具时许可数从 64 扣减、调完后立刻恢复 64；
3. 运行 `BenchmarkAndChaosSuiteTest#exp1` 和 `exp3`，核对控制台输出的 **`12.86x`** 和 **`-83.1%`**。

### ⚠️ 当前短板
- `ioConcurrencySemaphore(64)` 目前由 LLM 和 MCP 工具共享，未按依赖域拆分成独立舱壁；
- `.orTimeout()` 降级返回后，被放弃的底层 HTTP 请求仍会在后台跑完直到 socket read timeout，未做主动取消信号透传。

### 📌 生产延伸
- 升级 JDK 24（JEP 491 解除 `synchronized` Pinning）与转正后的 `StructuredTaskScope`，实现“父任务超时/取消时自动向所有子虚拟线程发 `interrupt()` 立即中断底层网络读”；同时按 LLM 和各 MCP 工具组拆分多级舱壁与 Resilience4j 断路器。

### 💬 一句话面试话术
> **“AI Agent 的高 I/O 等待特征完美契合 JDK 21 虚拟线程：200 并发 150ms TTFT 实测吞吐从 98.4 飙升到 1265.8 req/s（12.86×）。但生产落地必须配齐三道配套：用双层公平 `Semaphore` 护住数据库入口（32）与外调出口（64）；全仓主代码零 `synchronized` 配合 `-Djdk.tracePinnedThreads=full` 规避 Pinning；多路 `CompletableFuture` 扇出加 `.orTimeout()` 把慢故障 P95 压降 83.1%，同时在 `.exceptionally()` 中显式重抛 `StaleEpochException` 绝不吞掉脑裂信号。”**
