# 第 07 章：Kafka 异步调度与 Docker 零挂载安全沙箱

> **所属卷**：第三卷 · 持久化运行时与高并发基础设施  
> **对应源码**：`IncidentDispatchConsumer.java`、`PreciseDelayScheduler.java`、`delay_queue_pop.lua`、`TraceEventPipeline.java`、`SandboxSpec.java`、`TarArchiveBuilder.java`、`DockerJavaContainerRuntime.java`、`WarmSandboxPool.java`、`SandboxLogOffloader.java`  
> **前置阅读**：[06-Redis高阶实战-Lua治理与非阻塞SSE.md](./06-Redis高阶实战-Lua治理与非阻塞SSE.md)

---

## 1. 本章学习目标与知识衔接

到了第三卷的最后一章，我们要补齐高并发持久化 Agent 平台的最后两块基础设施拼图：
1. **异步流量削峰与精确延迟调度（Kafka + Redis ZSet）**：当线上故障在几秒内爆发上千条告警时，如何用 Kafka 削峰填谷却**绝不触发 Kafka Rebalance 风暴**？被上游 429 限流泊车的任务，怎么按任意毫秒指数退避精准唤醒？
2. **零信任代码/日志执行安全沙箱（Docker Engine + JUC 预热池）**：当微服务一次吐出几万行错误日志（直接塞给大模型会瞬间撑爆 Context 窗口并烧光预算），或者未来让 Agent 跑 Python 脚本做日志聚类时，怎么在不挂载宿主机任何目录、杜绝容器逃逸和跨任务污染的前提下，亚秒级完成隔离计算？

### 与《知光知识分享社区》的知识衔接

| 维度 | 《知光社区》里的做法 | AegisOps 里的演进与跃迁 |
| :--- | :--- | :--- |
| **Kafka 消费模型** | 消费线程里直接同步写库/更新 ES（单条耗时 < 50ms） | 单条 Agent 耗时 10s~10min，同步消费必触发 Rebalance → **Claim & Hand-off（背压门阀 + 虚拟线程移交 + 微秒级 Ack）** |
| **失败延迟重试** | 固定间隔重试或简单死信队列 | **Redis ZSet + Lua 原子弹出 + Full Jitter 指数退避**（任意毫秒精度 + MySQL `next_trigger_at` 持久化兜底） |
| **可观测审计** | 同步打日志 | **Kafka `agent.trace.events` 旁路管道**异步采集 Token/耗时/终态账单，零侵入主链路 |
| **隔离计算能力** | 无（传统纯 CRUD 后端） | **8 重内核安全加固 Docker 沙箱 + 内存 TAR 流 `putArchive` 零挂载 + `ArrayBlockingQueue` 预热池用完即毁** |

---

## 2. 前置零基础补课

### 2.1 什么是 Kafka `max.poll.interval.ms` 与 Rebalance 风暴？

Kafka 的消费者有一个“存活考勤机制”：同一个消费组里的每个消费者线程，每次 `poll()` 拉到一批消息并处理完，**必须在 `max.poll.interval.ms`（默认 5 分钟，生产常配更短）之内回来再次调用 `poll()` 打卡**。

- **在《知光社区》里**：处理一条点赞/发帖消息只要 10 毫秒，1 秒钟能打 100 次卡，从来不会触发超时。
- **在 AI Agent 里**：如果消费线程亲自同步去跑一个多轮 ReAct 诊断（动辄 30 秒 ~ 几分钟），一批拉了 20 条消息，这根消费线程要跑十几分钟才能回到 `poll()`！
- **灾难连锁反应（Rebalance 风暴）**：Broker 见你迟迟不打卡，判定你“假死”，立刻把你踢出消费组并把你的分区重新分给别的节点（Rebalance）——别的节点拿到同样的老 Offset 又开始跑一遍相同的长任务，接着也超时被踢……整个消费组陷入永无止境的**重复消费 + 反复重平衡死循环**！

**通俗类比：快递站“分拣员”与“外卖骑手”分工（Claim & Hand-off 模式）**
- Kafka Poll 线程是**站点分拣员**：它绝对不亲自骑车送 30 公里的远途件！它只做两件事——看一眼站里空闲骑手（`dispatchConcurrencySemaphore`）够不够；够的话，**几百微秒内把单子递给虚拟线程骑手，立刻签收 Offset 回到流水线继续分拣**！
- 你可能会问：“签收完 Offset 后，万一骑手在半路上连人带车撞墙（进程 `kill -9`）怎么办？消息不是丢了吗？”
- **精妙之处就在这里！** 早在发 Kafka 之前，任务就已经落盘在 MySQL `agent_run` 表里了（第 05 章）。骑手宕机后租约过期，`DurableReconciler` 5 秒后自动从 MySQL 捞起重试——**Kafka 只负责高性能削峰通知，MySQL 负责 100% 永不丢单的 At-Least-Once 真相源！**

### 2.2 什么是 Docker 零挂载（`putArchive` + `tmpfs`）与“用完即毁”预热池？

当我们要把不受信任的日志或 AI 生成的 Python 脚本扔进 Docker 容器里跑时，有两个致命陷阱：
1. **宿主机 Bind Mount（`-v /host/dir:/tmp`）的坑**：
   - 在 Windows WSL2 + Linux 混合开发/部署环境下，宿主机路径映射极易出错且跨平台行为不一致；
   - 更严重的是安全风险：恶意脚本可以通过符号链接/路径遍历探测或破坏宿主机目录，甚至写满宿主机磁盘。
   - **AegisOps 的零挂载解法**：根本不映射宿主机任何文件夹！容器根文件系统设为**完全只读（`--read-only`）**，只在容器内部挂载一块 **64MB 纯内存 `tmpfs` 到 `/tmp`**；Java 在内存里把脚本和日志直接打包成 TAR 字节流，通过 Docker API `putArchive` 注入 `/tmp` 执行！
2. **容器冷启动慢 vs 复用容器脏污染的矛盾**：
   - 每次来请求才 `docker create + start` 冷启动要几百毫秒到 1 秒多；
   - 如果把同一个容器反复给不同用户的任务复用，上一个任务留在内存/临时文件里的恶意代码或敏感数据会污染下一个任务！
   - **AegisOps 的预热池解法**：像“一次性纸杯机”——提前用 `ArrayBlockingQueue` 预热好一批干净的 `sleep 300` 空容器；任务来了毫秒级取出一个杯子装水喝完，**`finally` 里立刻捏扁扔掉（`forceRemoveContainer`，用完即毁）**，同时后台有界线程池悄悄补上一个全新的干净纸杯进队列！

---

## 3. 反例推演：三个异步调度与沙箱经典事故

### 场景一：Kafka 移交虚拟线程却忘了加背压

#### ❌ 反例：Poll 线程无条件 `virtualExecutor.submit(...)` 并立即 Ack
- **怎么崩**：大促故障瞬间涌入 5000 条告警消息。Poll 线程 1 秒内全部 Ack 并瞬间拉起 5000 个虚拟线程同时冲向 MySQL 抢租约！你的 HikariCP 连接池只有 20 条连接，5000 个虚拟线程瞬间全卡死在拿数据库连接超时上，雪崩报错。

#### ✅ 正解：双保险背压（`dispatchConcurrencySemaphore(32)` 有界等待）
见 `IncidentDispatchConsumer.java:53-68`：
- Poll 线程先调用 `dispatchSemaphore.tryAcquire(2, TimeUnit.SECONDS)`（最长只等 2 秒，远远小于 `max.poll.interval.ms`，绝不触发 Rebalance）；
- 如果拿到许可，移交给虚拟线程并在虚拟线程 `finally` 中释放许可，Poll 线程微秒级 `ack.acknowledge()`；
- 如果等满 2 秒本节点仍满载（32 个在途任务全在跑），**不提交 Ack 直接返回**，平滑反压保护下游 MySQL 与内存！

---

### 场景二：用 Kafka 建一堆 5s / 15s / 30s / 60s 阶梯延迟 Topic 做 429 重试

#### ❌ 反例：固定阶梯延迟 Topic
- **怎么崩**：当 50 个任务在 `12:00:05` 同时撞到上游大模型 429 限流，全被扔进 `delay-15s` Topic；到了 `12:00:20` 这 50 个任务**同一毫秒齐刷刷复活再撞一遍 429**，形成周期性“惊群共振”，谁也跑不过去！

#### ✅ 正解：Redis ZSet 任意毫秒延迟 + Full Jitter 随机抖动 + Lua 原子弹出
- 每个被限流的任务用 `computeExponentialBackoffWithJitterMs` 算出带随机打散的退避毫秒数（如第 1 次 1000~2000ms、第 2 次 2000~4000ms），写入 `ZADD aegis:delay:dispatch <triggerEpochMs> <runId>`；
- 后台用 `delay_queue_pop.lua` 原子执行 `ZRANGEBYSCORE` + `ZREM`，确保多节点并行扫描时每个到期的 `runId` **只会被弹出重新投递 Kafka 一次**；
- 同时配合 MySQL 的 `next_trigger_at`（第 05 章），就算 Redis 突然重启丢失 ZSet，5 秒后 MySQL `DurableReconciler` 依然能把到期的泊车任务全部捞回来！

---

### 场景三：裸跑 Python / 忽略标准输出大小限制

#### ❌ 反例：不限制容器输出字节数，直接把 `stdout` 全读进 JVM 内存
- **怎么崩**：如果恶意或异常日志触发脚本死循环疯狂 `print("A" * 1024)`，几秒钟就能往 `ByteArrayOutputStream` 塞进几个 GB 数据，直接把宿主机 Java Runtime 进程打出 `OutOfMemoryError: Java heap space`！

#### ✅ 正解：流式回调硬截断 + 8 重内核硬隔离
`DockerJavaContainerRuntime.java:108-129` 在逐帧读取容器输出时实时检查 `target.size() >= maxOutputBytes`（默认 **8192 字节**），超限立刻丢弃后续字节并打上 `truncated = true` 标记，彻底免疫“输出炸弹”！

---

## 4. 核心架构与真实源码逐行拆解

先看一张 Kafka 异步削峰、精确延迟重试与 Trace 旁路的全景协作图：

```mermaid
flowchart TB
    Ingest["IncidentIngestService<br/>两阶段告警风暴聚合 -> 写 MySQL"] --> Prod["IncidentDispatchProducer<br/>key = incidentFingerprint"]
    Prod --> T1[("Kafka Topic:<br/>aegis.incident.dispatch")]
    T1 --> Cons["IncidentDispatchConsumer<br/>(Claim & Hand-off)"]
    Cons --> Sem{"dispatchSemaphore<br/>tryAcquire(2s)"}
    Sem -- 满载 --> Defer["不 Ack 平滑反压"]
    Sem -- 获取许可 --> VT["ioVirtualExecutor 异步跑 engine.resume()<br/>Poll 线程微秒级 ack.acknowledge()"]

    VT -- "命中 429 / TPM 限流" --> Park["MySQL parkForDelayedRetryFenced<br/>+ 写 Redis ZSet(triggerEpochMs)"]
    Park --> ZSet[("Redis ZSet<br/>aegis:delay:dispatch")]
    ZSet -- "delay_queue_pop.lua 原子弹出" --> Sched["PreciseDelayScheduler"]
    Sched -- "到期重投" --> Prod

    VT -- "终态完成/取消/失败" --> TraceP["TraceEventPipeline"]
    TraceP --> T2[("Kafka Topic:<br/>aegis.trace.events")]
    T2 --> Collector["TraceCollector 异步归档与计费统计"]
```

### 4.1 Kafka Claim & Hand-off 背压消费：`IncidentDispatchConsumer.java`（L47-L86）

文件位置：`aegis-runtime/src/main/java/com/aegisops/runtime/async/IncidentDispatchConsumer.java`

```java
@KafkaListener(
        topics = KafkaTopics.INCIDENT_DISPATCH,
        groupId = "${aegis.kafka.dispatch-group:aegis-runtime-workers}",
        containerFactory = "manualAckKafkaListenerContainerFactory" // 显式开启手动 Ack！
)
public void onDispatch(ConsumerRecord<String, String> record, Acknowledgment ack) {
    String runId = record.value();
    long pollThreadStart = System.nanoTime();

    boolean acquired = false;
    try {
        // 1. 有界背压门阀（最多阻塞 2s，保护 HikariCP 连接池且绝不触碰 max.poll.interval.ms）
        acquired = dispatchSemaphore.tryAcquire(2, TimeUnit.SECONDS);
    } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
        return;
    }

    if (!acquired) {
        log.warn("[ClaimAndHandOff] Local worker bulkhead full; deferring dispatch for run={}", runId);
        return; // 不 Ack，平滑反压
    }

    try {
        // 2. 毫秒级移交 JDK 21 虚拟线程异步执行，释放后务必在 finally 归还许可
        ioVirtualExecutor.submit(() -> {
            try {
                engine.resume(runId);
            } catch (Exception ex) {
                log.error("[ClaimAndHandOff] Async execution error for run={}: {}", runId, ex.getMessage());
            } finally {
                dispatchSemaphore.release();
            }
        });
    } catch (RuntimeException ex) {
        dispatchSemaphore.release();
        throw ex;
    }

    // 3. 移交完成立刻手动提交 Offset（实测耗时通常仅几百微秒！）
    ack.acknowledge();
    long handOffUs = (System.nanoTime() - pollThreadStart) / 1000L;
    log.info("[ClaimAndHandOff] Handed off run={} partition={} offset={} in {} us",
            runId, record.partition(), record.offset(), handOffUs);
}
```

### 4.2 精确延迟重试调度：`PreciseDelayScheduler.java` 与 `delay_queue_pop.lua`

#### ① 原子弹出脚本：`delay_queue_pop.lua`（L1-L11）
```lua
-- KEYS[1] = aegis:delay:dispatch, ARGV[1] = nowEpochMs, ARGV[2] = batchLimit
local due = redis.call('ZRANGEBYSCORE', KEYS[1], '-inf', ARGV[1], 'LIMIT', 0, tonumber(ARGV[2]))
if #due > 0 then
    redis.call('ZREM', KEYS[1], unpack(due))
end
return due
```
**为什么要把 `ZRANGEBYSCORE` 和 `ZREM` 放进同一个 Lua 脚本？**  
如果不放进 Lua，两台 Runtime 实例在 `t = 1000ms` 同时 `ZRANGEBYSCORE` 都会查出同一批到期的 `runId`，然后重复往 Kafka 投递两遍！放进 Lua 后，谁抢先执行谁原子弹出并移除，彻底杜绝多节点重复捞单。

#### ② Full Jitter 指数退避公式：`PreciseDelayScheduler.java:53-58`
```java
public long computeExponentialBackoffWithJitterMs(int attempt, long baseMs, long maxMs) {
    long exp = baseMs * (1L << Math.min(attempt, 10));  // 指数增长：1s, 2s, 4s, 8s...
    long cap = Math.min(maxMs, exp);                    // 封顶上限（如 30s）
    long jitter = ThreadLocalRandom.current().nextLong(0, Math.max(1L, cap / 2));
    return Math.max(baseMs, (cap / 2) + jitter);        // [cap/2, cap) 区间内均匀随机打散防惊群
}
```

---

### 4.3 Docker 零挂载安全沙箱池核心源码拆解

#### ① 8 重内核级安全硬隔离规格：`SandboxSpec.java`（L18-L32）

| 隔离参数 | AegisOps 默认值 | 防御什么攻击？ |
| :--- | :--- | :--- |
| `networkMode` | `"none"` | 彻底断网！杜绝容器内恶意脚本外连反弹 Shell 或扫内网微服务 |
| `readonlyRootfs` | `true` | 根文件系统只读！杜绝篡改系统二进制文件或植入持久化后门 |
| `tmpfsOptions` | `"rw,nosuid,size=64m"` | `/tmp` 为 64MB 内存盘且禁 SUID，杜绝写满宿主机硬盘与提权 |
| `pidsLimit` | `64L` | 防 Fork 炸弹（`:(){ :\|:& };:`）耗尽宿主机内核进程表 |
| `memoryBytes` | `256MB` | 硬内存上限，防恶意脚本申请大数组把宿主机 OOM |
| `nanoCpus` | `0.5 核` | CPU 配额硬限，防挖矿或死循环脚本抢光宿主机算力 |
| `dropAllCapabilities` | `true` (`CAP_DROP=ALL`) | 剥夺全部 Linux 内核特权能力，最小权限原则 |
| `user` | `"65534:65534"` (`nobody`) | 强制非 root 低权用户运行 |

#### ② 零宿主机挂载的内存 TAR 流：`TarArchiveBuilder.java`（L21-L39）
```java
public static byte[] buildFromTextFiles(Map<String, String> files) {
    ByteArrayOutputStream bos = new ByteArrayOutputStream();
    try (TarArchiveOutputStream tarOut = new TarArchiveOutputStream(bos)) {
        tarOut.setLongFileMode(TarArchiveOutputStream.LONGFILE_POSIX);
        for (Map.Entry<String, String> entry : files.entrySet()) {
            byte[] content = entry.getValue().getBytes(StandardCharsets.UTF_8);
            TarArchiveEntry tarEntry = new TarArchiveEntry(entry.getKey());
            tarEntry.setSize(content.length);
            tarEntry.setMode(0644);
            tarOut.putArchiveEntry(tarEntry);
            tarOut.write(content);
            tarOut.closeArchiveEntry();
        }
        tarOut.finish();
    } ...
    return bos.toByteArray();
}
```
> **真实依赖排坑实录**：我们在引入 `docker-java-core:3.4.2` 与 `commons-compress:1.27.1` 时，曾遇到运行时抛 `NoSuchMethodError: FileTimes.toUnixTime`——原因是 `docker-java-core` 传递拉进来一个老版本 `commons-io`，在 `aegis-runtime/pom.xml` 中显式锁定 `commons-io:2.18.0` 后瞬间根治！

#### ③ 零 `synchronized` 懒加载与输出截断：`DockerJavaContainerRuntime.java`（L33-L148）
- L33-L61：使用 `ReentrantLock initLock` + `volatile DockerClient` 做线程安全双重检查懒加载（彻底规避 JDK 21 虚拟线程 Pinning）；
- L88-L93：`copyArchiveToContainerCmd(containerId).withTarInputStream(new ByteArrayInputStream(tarBytes)).withRemotePath("/tmp").exec()` 直接把内存 TAR 流灌入容器 `/tmp`；
- L116-L125：在 `ResultCallback.Adapter<Frame>` 中严格卡死 `maxOutputBytes = 8192`，超限自动截断并置位 `truncated = true`。

#### ④ 用完即毁预热池与主链路大日志分流：`WarmSandboxPool.java` & `SandboxLogOffloader.java`
看 `WarmSandboxPool.java:75-110` 的执行闭环：
```java
public SandboxExecutionResult executePythonAnalysis(String pythonScript, String logPayload, long timeoutMs) {
    acquireBulkhead(); // Semaphore 并发舱壁（默认 4），防止同时起太多容器拖垮宿主机
    String containerId = null;
    try {
        byte[] tarBytes = TarArchiveBuilder.buildFromTextFiles(Map.of(
                "analyze.py", pythonScript,
                "input.log", logPayload != null ? logPayload : ""
        ));
        containerId = warmQueue.poll(); // 优先 O(1) 借用预热容器
        if (containerId != null) {
            warmHitCount.incrementAndGet();
        } else {
            containerId = runtime.createAndStartWarmContainer(spec); // 池空时平滑兜底冷启动
        }
        runtime.uploadTarToTmp(containerId, tarBytes);
        return runtime.execCommand(containerId, new String[]{"python3", "/tmp/analyze.py", "/tmp/input.log"},
                timeoutMs, spec.maxOutputBytes());
    } finally {
        if (containerId != null) {
            runtime.forceRemoveContainer(containerId); // 铁律：用完即毁（One-Shot Destroy）！
            destroyedCount.incrementAndGet();
            replenishAsync();                          // 有界平台线程池(1~2 线程, DiscardPolicy)异步补池
        }
        sandboxBulkhead.release();
    }
}
```
在 `HybridAgentEngine.java:229`，初筛拉回的错误日志会经过 `SandboxLogOffloader.offloadIfOversized(logs)`（`SandboxLogOffloader.java:46-69`）：
- 未超过 `4000` 字符时零开销直接放行；
- 超过 `4000` 字符且开启 Docker 沙箱时，自动打包内存 TAR 扔进预热容器跑 Python `Counter.most_common(10)` 聚类压缩，只把精炼 Top-10 频次摘要回传给大模型；
- 未开启 Docker 时，优雅降级为确定性截断并附加 `...[TRUNCATED_FOR_CONTEXT_PROTECTION originalChars=...]` 提示标记，确保绝不撑爆大模型上下文！

---

## 5. IDEA Debug 断点追踪路线

### 路线 A：追踪 Kafka Claim & Hand-off 与 ZSet 精确延迟调度
1. **启动入口**：打开 `KafkaClaimAndHandOffIntegrationTest.java`（基于 Spring EmbeddedKafka，无需本机提前起 Kafka 进程），Debug 运行测试方法。
2. **断点清单与观察点**：
   - **断点 1**：`IncidentDispatchConsumer.java:53`（`onDispatch`）——观察 Poll 线程拿到 `dispatchSemaphore` 后将任务扔进 `ioVirtualExecutor` 并立刻 `ack.acknowledge()`，控制台打印 `Handed off run=... in xxx us`（微秒级！）。
   - **断点 2**：`PreciseDelayScheduler.java:83`（`pollAndDispatchDue`）——观察 `delay_queue_pop.lua` 原子弹出到期 `runId` 并重新投递回 Kafka。
   - **断点 3**：`TraceEventPipeline.java:58`（`onTraceEvent`）——观察终态事件通过 `agent.trace.events` 旁路异步归档。

### 路线 B：验证 Docker 零挂载内存 TAR 与预热池用完即毁
1. **启动入口**：打开 `WarmSandboxPoolTest.java`，Debug 运行全部用例（通过 `ContainerRuntime` 接口隔离，本机不开 Docker Daemon 也能完整单步验证预热命中、内存 TAR 字节流解包、用完即毁计数与异步补池）。
2. **断点清单**：`WarmSandboxPool.java:85`（观察 `warmQueue.poll()` 命中预热容器）→ `TarArchiveBuilder.java:24`（观察零磁盘落盘构造 TAR 字节流）→ `WarmSandboxPool.java:103`（观察 `finally` 强制销毁 + `replenishAsync()` 异步补回新容器）。

---

## 6. 避坑与面试升华

### ⚠️ 当前短板（坦诚认知）
1. **孤儿容器重启清理缺失**：`WarmSandboxPool` 的 `@PreDestroy` 会在优雅停机时清理 `warmQueue` 中的预热容器；但如果宿主机 JVM 被 `kill -9` 强杀，预热池里残余的 `sleep 300` 容器会多存活最多 5 分钟（或者需要定期按 Label 清理）。
2. **延迟队列弹出后宕机窗口**：`PreciseDelayScheduler` 从 Redis ZSet 原子弹出 `runId` 后、刚准备发 Kafka 前如果本节点瞬间宕机，该次内存投递会丢失——好在我们第 05 章的 MySQL `next_trigger_at` 依然持久化在库里，5 秒后 `DurableReconciler.recoverDueDelayedRuns()` 会兜底捞起，只是会多延迟几秒。
3. **Kafka 无独立死信队列（DLQ）告警**：当前 `IncidentDispatchConsumer` 消费逻辑极薄（只做移交，业务异常全在虚拟线程 + MySQL 状态机内消化），但若是消息体反序列化严重损坏的毒丸消息，生产上仍需配标准 DLT（Dead Letter Topic）防止卡住分区。

### 📌 生产延伸
1. **孤儿容器自动 GC**：创建容器时统一打上 Docker Label（`aegis.managed=true, aegis.worker=...`），服务启动和定时任务自动扫描清理过期孤儿容器。
2. **更强的内核隔离运行时**：普通 Docker `runc` 与宿主机共享 Linux 内核；金融/多租户 SaaS 生产环境只需实现 `ContainerRuntime` 接口即可无痛替换为 **gVisor (`runsc`)** 或 **Firecracker microVM**（AWS Lambda 同款虚拟化强隔离）。
3. **Trace 管道对接 ClickHouse / Langfuse**：将 `TraceEventPipeline` 消费者从内存列表升级为批量写入 ClickHouse + Grafana 看板，实现按租户、按模型、按故障类型的实时 Token 成本归因与延迟 P99 监控。

### 💬 一句话面试话术

> **Q：AI Agent 跑一次动辄几十秒，接入 Kafka 怎么避免 Rebalance 风暴？如果大模型要跑脚本分析海量日志怎么做安全隔离？**  
> **话术**：“Kafka 侧我们采用 Claim & Hand-off 架构：消费线程先过有界 `Semaphore` 背压门阀保护 HikariCP，再微秒级把任务移交给 JDK 21 虚拟线程并手动 Ack，把 `poll()` 线程卡顿压到毫秒级以内彻底消除 Rebalance；移交后即使进程宕机，也由 MySQL 持久化租约和 `DurableReconciler` 兜底保证 At-Least-Once；429 限流重试走 Redis ZSet + Lua 原子弹出 + Full Jitter 指数退避。安全沙箱侧我们基于 `docker-java` 做了 8 重内核硬隔离（断网、只读根盘、64MB `tmpfs`、`CAP_DROP=ALL`、非 root、PID/CPU/内存硬限），通过内存 TAR 流 `putArchive` 实现零宿主机 Bind Mount，并用 `ArrayBlockingQueue` 预热池严格做到‘借用免冷启、用完即毁、后台异步补池’。”
