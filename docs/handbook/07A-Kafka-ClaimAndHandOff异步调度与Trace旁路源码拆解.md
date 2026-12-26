# 07A - Kafka Claim & Hand-off 异步调度与 Trace 旁路全源码拆解

> **所属卷**：第三卷 · MySQL 持久化内核、Redis 高阶治理与异步安全底座  
> **阅读难度**：★★★☆☆（彻底解决 AI 长任务接入 Kafka 必炸的 Rebalance 风暴）  
> **前置阅读**：[06C-跨实例非阻塞分布式SSE网关-RedisStreamSseBroker逐行精读.md](./06C-跨实例非阻塞分布式SSE网关-RedisStreamSseBroker逐行精读.md)

---

## 本课源码定位导航表

| 涉及文件（相对仓库根目录） | 核心类 | 关键内容 | 起止行号 |
| :--- | :--- | :--- | :---: |
| `aegis-runtime/src/main/java/com/aegisops/runtime/async/KafkaTopics.java` | Topic 常量契约 | `agent.incident.dispatch` 与 `agent.trace.events` | L1–L13 |
| `aegis-runtime/src/main/java/com/aegisops/runtime/async/KafkaRuntimeConfig.java` | 手动提交容器工厂 | `AckMode.MANUAL_IMMEDIATE` 配置 | L1–L27 |
| `aegis-runtime/src/main/java/com/aegisops/runtime/async/IncidentDispatchProducer.java` | 任务派发生产者 | 按 `incidentFingerprint` 分区投递 `runId` | L1–L38 |
| `aegis-runtime/src/main/java/com/aegisops/runtime/async/IncidentDispatchConsumer.java` | Claim & Hand-off 消费者 | `dispatchSemaphore` 背压 + 虚拟线程移交 + 微秒 Ack | L1–L87 |
| `aegis-runtime/src/main/java/com/aegisops/runtime/async/TraceEventPipeline.java` | 异步可观测计费旁路 | `publish()` / `@KafkaListener onTraceEvent()` | L1–L74 |

---

## 一、零基础通识课：为什么在 Kafka 消费线程里直接跑 Agent 会引发“Rebalance 风暴”？

### 1.1 先懂 Kafka 消费者的两条内部线程
很多同学用过 `@KafkaListener`，但不知道 Kafka 客户端底层其实有**两套考勤机制**：
1. **心跳线程（Heartbeat Thread）**：后台默默给 Broker 发心跳（`session.timeout.ms`），证明“我进程还活着”；
2. **业务拉取线程（Poll Thread）**：真正执行你 `@KafkaListener` 方法的线程！Kafka 有一个致命参数叫 **`max.poll.interval.ms`**（默认 5 分钟，很多公司设为 1~2 分钟）——如果 Poll 线程拉回一批消息（比如默认 `max.poll.records = 500` 条）后，超过 `max.poll.interval.ms` 还没处理完回来再次调用 `poll()`，**Broker 会直接判定你“活死人卡死了”，强行把你踢出消费组，触发全组 Rebalance（分区重平衡）！**

### 1.2 生活类比：快递站“分拣员”绝不能亲自骑车送 30 公里远途件！
- **❌ V1 朴素同步消费**：
  ```java
  @KafkaListener(topics = "agent.incident.dispatch")
  public void onDispatch(String runId) {
      engine.resume(runId); // 跑 60 秒大模型！1 批拉回 10 条就是 10 分钟！
  }
  ```
  **怎么崩？**：分拣员（Poll 线程）亲自骑车去送 10 分钟的远途件，5 分钟考勤超时被踢出消费组 → 站长把他的货全部分给分拣员 B → 分拣员 B 拿到同一个老 Offset 又开始跑一遍相同的 10 分钟 Agent → 又超时被踢 → **全消费组陷入死循环重复消费 + 反复 Rebalance 雪崩！**
- **⚠️ V2 常见半成品坑（盲目异步移交不加背压）**：Poll 线程直接 `virtualExecutor.submit(() -> engine.resume(runId))` 并立刻 Ack！
  **怎么崩？**：大促雪崩涌入 5000 条告警，Poll 线程 1 秒内全部 Ack 并瞬间启动 5000 个虚拟线程同时冲向 MySQL 抢租约，HikariCP 20 条连接当场打爆！
- **✅ V3 AegisOps 生产级方案（Claim & Hand-off + 有界背压 + MySQL 兜底）**：
  1. **只传瘦指针**：Kafka 消息体里**只传 16 字节的 `runId`**（完整请求早就安全落盘在 MySQL `agent_run` 了！），消息 Key 用 `incidentFingerprint` 保证同源故障有序路由到同一分区；
  2. **有界背压门阀**：Poll 线程先调 `dispatchSemaphore.tryAcquire(2, TimeUnit.SECONDS)`（最多只等 2 秒，远远小于 `max.poll.interval.ms`，绝不触发 Rebalance！）；
  3. **微秒移交 + 立即手动 Ack**：拿到许可后把 `engine.resume(runId)` 扔给 JDK 21 虚拟线程（在虚拟线程 `finally` 里归还许可），Poll 线程**几百微秒内立刻 `ack.acknowledge()`** 回到 `poll()` 循环；
  4. **宕机绝不丢单**：移交完、Ack 完，万一虚拟线程跑一半机器 `kill -9` 宕机怎么办？**完全不怕！** 因为 MySQL `agent_run` 里记着租约，15 秒过期后 `DurableReconciler` 自动捞起续跑！**Kafka 负责高吞吐异步通知，MySQL 负责 100% At-Least-Once 真相源！**

---

## 二、完整源码逐行精读

### 2.1 显式手动提交容器工厂：`KafkaRuntimeConfig.java`（L1–L27）
```java
@Configuration
@ConditionalOnProperty(name = "aegis.kafka.enabled", havingValue = "true") // ① 按需开关：本地单机演示可关 Kafka 无痛跑通！
public class KafkaRuntimeConfig {

    @Bean
    public ConcurrentKafkaListenerContainerFactory<String, String> manualAckKafkaListenerContainerFactory(
            ConsumerFactory<String, String> consumerFactory
    ) {
        ConcurrentKafkaListenerContainerFactory<String, String> factory =
                new ConcurrentKafkaListenerContainerFactory<>();
        factory.setConsumerFactory(consumerFactory);
        // ② ★ 核心配置：关闭默认 BATCH 自动提交，强制 MANUAL_IMMEDIATE！
        //    只有在我们确认拿到背压许可并成功 submit 进虚拟线程后，才由代码显式调用 ack.acknowledge() 立即提交 Offset！
        factory.getContainerProperties().setAckMode(ContainerProperties.AckMode.MANUAL_IMMEDIATE);
        return factory;
    }
}
```
对应 `application.yml:27-33`：消费者 `enable-auto-commit: false`、`auto-offset-reset: earliest`，生产者 `acks: all`（Leader + ISR 全部落盘才返回成功，防 Broker 宕机丢消息）。

---

### 2.2 派发生产者：`IncidentDispatchProducer.java`（L1–L38）
```java
@Component
public class IncidentDispatchProducer {

    private final KafkaTemplate<String, String> kafkaTemplate;
    private final boolean kafkaEnabled;

    // ① ★ 注意用的是 ObjectProvider<KafkaTemplate> 而不是直接注入 KafkaTemplate！
    //    为什么？因为当 aegis.kafka.enabled=false 或在无 Kafka 单元测试里排除 KafkaAutoConfiguration 时，
    //    直接注入会报 NoSuchBeanDefinitionException 启动失败；用 ObjectProvider.getIfAvailable() 优雅兼容！
    public IncidentDispatchProducer(
            ObjectProvider<KafkaTemplate<String, String>> kafkaTemplateProvider,
            @Value("${aegis.kafka.enabled:false}") boolean kafkaEnabled
    ) {
        this.kafkaTemplate = kafkaTemplateProvider.getIfAvailable();
        this.kafkaEnabled = kafkaEnabled;
    }

    public boolean dispatch(String fingerprint, String runId) {
        if (!kafkaEnabled || kafkaTemplate == null) {
            return false;
        }
        // ② ★ Key = incidentFingerprint（保证同一服务的同源故障永远路由到同一个 Partition，天然局部有序！）
        //    Value = runId（仅 16 字节瘦指针，极度省 Kafka 磁盘和带宽！）
        kafkaTemplate.send(KafkaTopics.INCIDENT_DISPATCH, fingerprint, runId);
        return true;
    }
}
```

---

### 2.3 Claim & Hand-off 背压消费者：`IncidentDispatchConsumer.java`（全量 87 行逐行拆解）

```java
@Component
@ConditionalOnProperty(name = "aegis.kafka.enabled", havingValue = "true")
public class IncidentDispatchConsumer {

    private final HybridAgentEngine engine;
    private final ExecutorService ioVirtualExecutor;
    private final Semaphore dispatchSemaphore; // 默认 32 并发在途任务舱壁

    @KafkaListener(
            topics = KafkaTopics.INCIDENT_DISPATCH,
            groupId = "${aegis.kafka.dispatch-group:aegis-runtime-workers}",
            containerFactory = "manualAckKafkaListenerContainerFactory"
    )
    public void onDispatch(ConsumerRecord<String, String> record, Acknowledgment ack) {
        String runId = record.value();
        long pollThreadStart = System.nanoTime();

        // ① ★ 有界背压门阀：最多阻塞等 2 秒！
        //    - 节点空闲时：0 纳秒立刻拿到许可！
        //    - 节点满载（已有 32 个 Agent 在途）：最多等 2 秒看有没有刚跑完腾出位置的，
        //      绝不无限死等（防触发 max.poll.interval.ms Rebalance）！
        boolean acquired = false;
        try {
            acquired = dispatchSemaphore.tryAcquire(2, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return;
        }

        if (!acquired) {
            // ② 2 秒后依然满载：不调 ack.acknowledge()，直接返回平滑反压！保护下游 MySQL 连接池不被冲垮！
            log.warn("[ClaimAndHandOff] Local worker bulkhead full; deferring dispatch for run={}", runId);
            return;
        }

        try {
            // ③ 毫秒级移交 JDK 21 虚拟线程异步驱动持久化状态机！
            ioVirtualExecutor.submit(() -> {
                try {
                    engine.resume(runId);
                } catch (Exception ex) {
                    // 捕获所有异常防虚拟线程静默失败（底层 MySQL 状态与 Reconciler 负责重试自愈）
                    log.error("[ClaimAndHandOff] Async execution error for run={}: {}", runId, ex.getMessage());
                } finally {
                    // ④ ★ 无论成败，虚拟线程结束必释放舱壁许可！
                    dispatchSemaphore.release();
                }
            });
        } catch (RuntimeException ex) {
            // ⑤ 防御性归还：万一 submit 本身抛 RejectedExecutionException（如容器正在关闭），绝不能泄漏许可！
            dispatchSemaphore.release();
            throw ex;
        }

        // ⑥ ★ 移交完毕立刻手动签收 Offset！Poll 线程耗时实测仅几百微秒，彻底告别 Rebalance 风暴！
        ack.acknowledge();
        long handOffUs = (System.nanoTime() - pollThreadStart) / 1000L;
        log.info("[ClaimAndHandOff] Handed off run={} partition={} offset={} in {} us",
                runId, record.partition(), record.offset(), handOffUs);
    }
}
```

---

### 2.4 异步可观测计费旁路：`TraceEventPipeline.java`（L39–L66）

为什么不在 `HybridAgentEngine.finishRun()` 里直接同步写 ClickHouse / ES / 计费账单库？
因为**主诊断链路的核心目标是尽快把排障结果吐给运维**！把 `AgentTraceEvent`（含 `runId`, `fingerprint`, `eventType`, `status`, `promptTokens`, `completionTokens`, `durationMs`, `terminationReason`）异步丢进独立 Topic **`agent.trace.events`**（消费者组 `aegis-trace-collector`），就能实现**计费归因、离线 Eval 采集、延迟监控大盘与主链路 100% 物理削峰解耦**！

---

## 三、小白看源码必卡 5 问（FAQ）

1. **Q：当 `acquired == false`（节点满载 32 个在途任务）直接 `return` 不调用 `ack.acknowledge()` 时，Spring Kafka 接下来会干嘛？**  
   **A**：Offset 没有提交，而且下一条消息消费若也不提交，当前分区消费进度会暂停在当前位置（或等待下一次重拉/重平衡），从而自然把上游洪峰拦在 Kafka 磁盘队列里缓冲，避免把后端 Java 节点和 MySQL 压垮！同时就算极端滞留，MySQL 里的任务也能被其他空闲节点的 `DurableReconciler` 捞走分担。

2. **Q：如果 `ack.acknowledge()` 在 `ioVirtualExecutor.submit(...)` 之前调用行不行？**  
   **A**：**不行！** 一定要先成功 `submit` 进虚拟线程，再 `ack.acknowledge()`；如果先 Ack 再 `submit`，万一容器刚好在停机 `submit` 抛 `RejectedExecutionException`，这批 Offset 就白提交了（虽然 MySQL Reconciler 5 秒后依然能兜底，但先移交再 Ack 是更严谨的顺序）。

3. **Q：为什么 Kafka 生产者只传 16 字节的 `runId`，不把整个 `IncidentRequest` JSON 塞进 Kafka 消息体里？**  
   **A**：这就是经典的 **Claim Check（行李寄存牌）模式**！好处有三：① Kafka 消息极小、吞吐极高；② 避免“Kafka 里的请求和 MySQL 里的状态出现两份数据源不一致”；③ 后续 `PreciseDelayScheduler` 延迟重试和 `DurableReconciler` 崩溃恢复重新派发时，只需要传同一个 `runId`，消费者统一走 `engine.resume(runId)` 即可，入口高度收敛！

4. **Q：`TraceEventPipeline.java:53` 上写了 `autoStartup = "${aegis.kafka.enabled:false}"`，这和 `@ConditionalOnProperty` 有啥区别？**  
   **A**：因为即使 Kafka 关闭（比如单元测试和单机演示模式），`HybridAgentEngine` 和 `IncidentController#listTraces()` 依然需要注入 `TraceEventPipeline` Bean（退化为写入内存 `CopyOnWriteArrayList` 供前端查看轨迹）！如果加 `@ConditionalOnProperty` 整个 Bean 就不存在了，注入会报错；只关 `@KafkaListener` 的 `autoStartup`，既保留了 Bean 的内存降级能力，又不去连不存在的 Kafka Broker！

5. **Q：为什么本机没装 Kafka 也能直接运行 `KafkaClaimAndHandOffIntegrationTest`？**  
   **A**：我们在测试中引入了 `spring-kafka-test` 的 **`@EmbeddedKafka`**！跑测试时 JVM 会在内存临时拉起一个真实 Kafka Broker（完整支持 Partition、ConsumerGroup、Manual Ack、Offset 提交），测完自动销毁，零环境依赖！

---

## 四、IDEA 逐行 Debug 作业 + 面试升华

### 动手 Debug 实操
打开 `KafkaClaimAndHandOffIntegrationTest.java`，在 `IncidentDispatchConsumer.java:53`（`tryAcquire`）和 L83（`ack.acknowledge()`）打 2 个断点，Debug 运行：观察 `record.key()` 正是 `incidentFingerprint`、`record.value()` 是 `runId`，且从进入到 `ack.acknowledge()` 完成日志输出 `in xxx us`（微秒级移交）！

### ⚠️ 当前短板
- 未配置针对反序列化严重损坏毒丸消息的独立 Dead Letter Topic（DLT）路由与告警；
- `dispatchSemaphore.tryAcquire(2s)` 满载返回不 Ack 时，在 Spring Kafka 默认配置下当前同批次剩余记录仍会继续循环回调，生产可结合 `Container.pause()` / `resume()` 实现更优雅的分区级背压暂停。

### 📌 生产延伸
- 接入 Kafka Consumer `pause()` / `resume()` 联动背压（在途任务 > 80% 时暂停拉取分区，降回 50% 自动恢复）；配置 `DefaultErrorHandler` + `DeadLetterPublishingRecoverer` 将不可解析毒丸消息路由至 `agent.incident.dispatch.DLT`。

### 💬 一句话面试话术
> **“AI Agent 单次执行长达数十秒，若在 `@KafkaListener` 线程里同步跑必触发 `max.poll.interval.ms` Rebalance 风暴；我们采用 Claim & Hand-off 架构：Kafka 仅传递 16 字节 `runId` 瘦指针并按告警指纹分区，消费者先过 `dispatchSemaphore(32)` 有界等待背压护住 HikariCP，再微秒级移交 JDK 21 虚拟线程并立刻 `MANUAL_IMMEDIATE` 提交 Offset；移交后的宕机容错完全交由 MySQL 持久化租约与 Reconciler 兜底，同时通过 `agent.trace.events` 旁路解耦计费与可观测采集。”**
