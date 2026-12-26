# 06 - Phase 3 代码解析笔记：高并发治理、非阻塞 SSE、Kafka 异步调度与安全沙箱（面向学习与面试）

> **Phase 3 核心目标**：把 Durable Agent Runtime 升级为**扛得住告警风暴、管得住 Token 预算、跨实例不断流、无 Rebalance 风暴、安全隔离大日志脚本**的生产级分布式平台。

---

## 一、Redis Lua 原子治理：两阶段告警风暴聚合 + TPM/RPM 双阶段限流

### 1. 两阶段告警风暴聚合（Review D3：防静默吃单）
- **源码位置**：
  - `aegis-runtime/src/main/resources/lua/alert_storm_acquire.lua`
  - `aegis-runtime/src/main/resources/lua/alert_storm_confirm.lua`
  - `aegis-runtime/src/main/java/com/aegisops/runtime/governance/AlertStormAggregator.java`
  - `aegis-runtime/src/main/java/com/aegisops/runtime/async/IncidentIngestService.java`
- **为什么不能简单 `SET NX EX 60`？**
  - 如果直接用 `SET NX EX 60` 抢占 60 秒窗口，但紧接着写 MySQL `agent_run` 失败了，这 60 秒内所有同指纹告警都会被 Redis 误判为重复而静默吞掉！
- **两阶段解法**：
  1. **阶段一（短占位）**：`alert_storm_acquire.lua` 原子写入 `PENDING:{token}`（仅 5s TTL）并初始化计数为 `1`；同时涌入的 20 条并发告警里只有 1 条拿到 `NEW_PENDING`，其余 19 条原子 `INCR` 计数并返回 `MERGED`。
  2. **阶段二（落库确认）**：只有当 `engine.createRun(request)` 成功落盘 MySQL 后，才调用 `alert_storm_confirm.lua` 将 Key 升级为 `ACTIVE:{runId}` 并续期至 60s；若 DB 写失败则 `releasePending` 立刻释放占位。

### 2. LLM 双阶段 TPM + RPM + 单任务 Budget 限流（Review R3）
- **源码位置**：
  - `aegis-runtime/src/main/resources/lua/tpm_rpm_reserve.lua`
  - `aegis-runtime/src/main/resources/lua/tpm_rpm_reconcile.lua`
  - `aegis-runtime/src/main/java/com/aegisops/runtime/governance/LlmTokenRateLimiter.java`
- **核心学习点（大模型后端高频面试题）**：
  - 传统接口按 QPS/RPM 限流，但大模型 1 个 32K 上下文请求的算力消耗等于 50 个短请求，且**请求发出前不知道大模型最终会输出多少 Token**！
  - **两阶段预扣-校准模型**：
    1. **预扣（Reserve）**：发请求前按 `estimatedTokens` 原子校验并预扣当前分钟的 RPM、TPM 和单任务 Budget，并写一条短 TTL 存根 `aegis:rl:res:{runId}:{stepKey}`；超限则不改计数器并直接返回精确的 `retryAfterMs`。
    2. **校准（Reconcile）**：拿到大模型真实返回的 `usage (prompt + completion)` 后，Lua 读取并**删除存根**（保证幂等，重复调用绝不二次退还！），按 `delta = actual - reserved` 多退少补。
    3. **崩溃防泄漏**：分钟级 TPM 桶自然过期，单任务累计 Budget 可通过 `syncRunBudgetFromDb` 以 MySQL `agent_step_log` 为真相源定期对账修正。

---

## 二、跨实例非阻塞 SSE 断线续传（Review D2：彻底避开 Lettuce 连接池耗尽）

- **源码位置**：
  - `aegis-runtime/src/main/java/com/aegisops/runtime/sse/RedisStreamSseBroker.java`
  - `aegis-runtime/src/main/java/com/aegisops/runtime/controller/RunStreamController.java`

```mermaid
sequenceDiagram
    participant Worker as Worker 节点 B
    participant Stream as Redis Stream (aegis:sse:run:{id})
    participant PubSub as Redis Pub/Sub (共享单连接)
    participant GW as Gateway 节点 A
    participant Client as 前端浏览器

    Worker->>Stream: 1. XADD MAXLEN ~ 2000 (持久化 + 单调 entryId)
    Worker->>PubSub: 2. PUBLISH aegis:sse:notify:{id} (20B 轻量唤醒)
    PubSub-->>GW: 3. 唤醒本节点活跃订阅者
    GW->>Stream: 4. 非阻塞 XRANGE (lastSentId + 拉取增量
    GW-->>Client: 5. 推送 SSE (id: entryId, event: type, data: payload)

    Note over Client: ⚡ 网络闪断重连，携带 Header: Last-Event-ID = id2
    Client->>GW: 6. GET /api/v1/runs/{id}/stream (Last-Event-ID: id2)
    GW->>Stream: 7. 非阻塞 XRANGE (id2 + 精准补发 [id3, id4]
    GW-->>Client: 8. 零丢事件无缝衔接后续实时流 + 15s :heartbeat 保活
```

- **两个极容易踩的生产级坑**：
  1. **绝不用每连接独占 `XREAD BLOCK`**：Spring Data Redis 底层 Lettuce 默认共享单 TCP 连接，阻塞命令会把整个节点的 Redis 读写拖死。改用“**Stream 存数据 + 1 条共享 Pub/Sub 唤醒 + 非阻塞 `XRANGE` 增量拉取**”，千级并发 SSE 仅占 1 条监听连接！
  2. **代理层防缓冲**：`RunStreamController` 显式写入响应头 `X-Accel-Buffering: no` 与 `Cache-Control: no-cache`，防止 Nginx 攒够 4KB 才一次性吐给前端导致“打字机卡顿”。

---

## 三、Kafka Claim & Hand-off 异步调度 + ZSet 精确延迟重试（Review D1 & D8）

- **源码位置**：
  - `aegis-runtime/src/main/java/com/aegisops/runtime/async/IncidentDispatchConsumer.java`
  - `aegis-runtime/src/main/java/com/aegisops/runtime/async/PreciseDelayScheduler.java`
  - `aegis-runtime/src/main/java/com/aegisops/runtime/async/TraceEventPipeline.java`
- **为什么必须用 Claim & Hand-off？**
  - Agent 排查耗时 2~5 分钟，如果在 `@KafkaListener` 专用消费线程中同步执行，必然超过 `max.poll.interval.ms` 触发 **Consumer Group Rebalance 风暴** 与分区队头阻塞。
  - `IncidentDispatchConsumer` 收到 `runId` 后，**毫秒级移交给 `ioVirtualExecutor` 异步跑 `engine.resume(runId)` 并立即 `ack.acknowledge()`**；移交后即使 Worker 宕机，也由 Phase 2 的 **MySQL `lease_expire_at` + `DurableReconciler`** 兜底恢复！
- **精确延迟重试（`PreciseDelayScheduler`）**：
  - 通过 `computeExponentialBackoffWithJitterMs` 计算带 **Full Jitter** 的指数退避（防上游 429 恢复瞬间惊群），写入 Redis ZSet（`score = triggerEpochMs`），定时由 `delay_queue_pop.lua` 原子弹出到期任务重新投回 Kafka `agent.incident.dispatch`。
- **异步观测管道（`TraceEventPipeline`）**：
  - 每次 Run 终态（完成/挂起/失败）异步发布 `AgentTraceEvent` 到 Kafka `agent.trace.events`，彻底解耦主链路与后续的成本账单/Eval 评测落库。

---

## 四、Docker 零宿主机挂载预热安全沙箱池（Review R4 & D6）

- **源码位置**：
  - `aegis-runtime/src/main/java/com/aegisops/runtime/sandbox/SandboxSpec.java`
  - `aegis-runtime/src/main/java/com/aegisops/runtime/sandbox/TarArchiveBuilder.java`
  - `aegis-runtime/src/main/java/com/aegisops/runtime/sandbox/DockerJavaContainerRuntime.java`
  - `aegis-runtime/src/main/java/com/aegisops/runtime/sandbox/WarmSandboxPool.java`
- **4 个生产级亮点**：
  1. **零信任硬隔离（`SandboxSpec.hardenedDefault()`）**：`--network=none`（断网防外泄）、`--read-only`（只读根文件系统）、`/tmp` 64MB `tmpfs`、`--pids-limit=64`（防 Fork Bomb）、`--memory=256m`、`--cpus=0.5`、`--cap-drop=ALL`、非 root 用户 `65534:65534`、8KB 输出截断与硬超时。
  2. **零宿主机 Bind Mount（`TarArchiveBuilder`）**：用 `commons-compress` 把 `analyze.py` 与 `input.log` 打包成内存 TAR 字节流，通过 Docker API `putArchive` 注入容器 `/tmp`，完美避开 Windows WSL2 路径挂载坑与宿主机目录暴露风险。
  3. **预热池 + 用完即毁（`WarmSandboxPool`）**：用 JUC `ArrayBlockingQueue` 预先养好空闲容器省掉冷启动；每次借出执行完毕在 `finally` 中**强制销毁容器**杜绝跨任务污染，再用有界平台线程池异步补池。

---

## 五、Phase 3 面试自测 6 连问

1. **为什么不用一条 `SET NX EX 60` 做告警聚合，而要拆成 `PENDING(5s) -> DB落库 -> ACTIVE(60s)` 两阶段？**
2. **大模型流式输出前不知道最终消耗多少 Token，你的 TPM 限流是怎么做到既不超发又不永久多扣的？如果重复触发校准怎么办？**
3. **跨实例 SSE 断线续传为什么既不单用 Redis Pub/Sub，也不给每个前端连接开一个 Redis Streams `XREAD BLOCK`？**
4. **Kafka 消费长耗时 Agent 任务为什么会导致 Rebalance？你用 Claim & Hand-off 立刻 ack 之后，如果进程宕机消息丢了怎么办？**
5. **在 Windows / Linux 上调度 Docker 安全沙箱分析大日志，为什么放弃宿主机目录挂载而改用内存 TAR 流 `putArchive` + `tmpfs`？**
6. **预热容器池为什么要“用完即毁 + 异步补池”，而不是像数据库连接池一样复用同一个容器？**
