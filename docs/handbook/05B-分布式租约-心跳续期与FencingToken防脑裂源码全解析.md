# 05B - 分布式租约、心跳续期与 `epoch` Fencing Token 防脑裂源码全解析

> **所属卷**：第三卷 · MySQL 持久化内核、Redis 高阶治理与异步安全底座  
> **阅读难度**：★★★☆☆（分布式系统皇冠级考点，彻底讲穿 GC 暂停脑裂与围栏令牌）  
> **前置阅读**：[05A-MySQL持久化状态机建模-4张核心表与复合索引.md](./05A-MySQL持久化状态机建模-4张核心表与复合索引.md)

---

## 本课源码定位导航表

| 涉及文件（相对仓库根目录） | 核心类 | 关键方法 | 起止行号 |
| :--- | :--- | :--- | :---: |
| `aegis-runtime/src/main/java/com/aegisops/runtime/durable/LeaseManager.java` | 分布式租约管理器 | `tryClaimAs()` / 后台守护心跳 / `LeaseHandle.close()` | L1–L122 |
| `aegis-runtime/src/main/java/com/aegisops/runtime/durable/StaleEpochException.java` | 脑裂围栏异常 | 过期节点拒杀信号 | 全文 |
| `aegis-runtime/src/main/java/com/aegisops/runtime/persistence/AgentRunRepository.java` | 租约与状态 CAS SQL | `tryClaimLease()` / `renewLease()` / `transitionStatusFenced()` / `verifyEpoch()` | L99–L246, L303–L310 |
| `aegis-runtime/src/main/java/com/aegisops/runtime/persistence/AgentStepLogRepository.java` | 步骤表 Fencing 校验 | `upsertDispatchingFenced()` / `markSucceededFenced()` / `markFailedFenced()` | L78–L212 |

---

## 一、零基础通识课：为什么普通分布式锁（如 Redis `SETNX + TTL`）防不住脑裂？

很多同学在面试时说：“我给任务加了把 15 秒的分布式锁，有锁的节点才能执行，所以不会并发写乱！”
大厂资深面试官一听就会笑着追问：**“如果持有锁的 Worker A 突然发生了 20 秒 Full GC（Stop-The-World），锁过期被 Worker B 抢走了，20 秒后 Worker A 醒来继续写数据库，你的分布式锁怎么拦住它？”**

### 1.1 脑裂事故逐秒还原（为什么锁本身救不了你）

```text
时间    Worker A (JVM 节点 1)                    MySQL 数据库                       Worker B (JVM 节点 2)
──────────────────────────────────────────────────────────────────────────────────────────────────────────
00:00   抢到锁 (TTL=15s)                         run-001: owner=A, epoch=2
00:02   💥 触发 20 秒 Full GC，所有线程冻结！
        （连心跳续期线程也被 JVM 冻住了！）
00:15   （仍在冻结中...）                        lease_expire_at 已过期！
00:16                                            run-001: owner=B, epoch=3  <────── Worker B 发现租约过期，合法接管！
00:18                                            B 正常推进到 INVESTIGATING 并写库
00:22   ⚡ Worker A 从 GC 中苏醒！
        它完全不知道自己睡了 20 秒！
        内存里仍然以为“我刚才抢到锁了呀”！
        拿着旧状态和旧 epoch=2 去 UPDATE MySQL ──► 如果 SQL 不校验 epoch：
                                                   ❌ B 的新数据直接被 A 覆盖写脏！
                                                 ► 如果 SQL 强校验 WHERE epoch = 2：
                                                   ✅ 数据库里现在是 epoch = 3！
                                                   ✅ 影响行数 = 0 -> 立刻抛 StaleEpochException！
                                                   ✅ Worker A 当场终止，Worker B 毫发无损！
```

### 1.2 生活类比：酒店电子门卡的“代次递增（Fencing Token）”
- 分布式锁（Lease）= **你的入住登记**（告诉你现在房间归你住，每 5 秒在前台续一次）；
- Fencing Token（`epoch`）= **每次换房客时，前台系统自动把门锁密码代数 `+1`**！
  - 房客 A 住进去拿第 `2` 代卡；超时退房后，房客 B 住进去，门锁立刻升级成第 `3` 代；
  - 房客 A 即使偷偷留了第 `2` 代卡回来刷门，**门锁本身（MySQL 存储层）**只认最新代数 `3`，直接亮红灯拒之门外！

**核心结论**：防脑裂的最后一道墙**绝不能建在容易暂停的客户端内存里，必须建在底层存储（MySQL）的单调递增 `epoch` 条件校验上！**

---

## 二、架构演进推演：我们在 Deep Review 里亲手修掉的 P0-1 真坑

```sql
-- ❌ V1 朴素 CAS 写法（存在严重并发踢人漏洞！）：
UPDATE agent_run
   SET lease_owner = :workerId, lease_expire_at = :expireAt, epoch = epoch + 1
 WHERE run_id = :runId
   AND epoch = :expectedEpoch;
```
- **怎么崩？**：假设 Kafka 重复投递了同一个 `runId`。Worker A 在 `t=0s` 抢占成功（`epoch=2`, `lease_expire_at = t+15s`），正在健康跑诊断。`t=1s` 时 Worker B 收到重复消息，先查 DB 看到 `epoch=2`，紧接着执行上面这条 V1 SQL——因为没有检查 `lease_expire_at` 有没有过期，**Worker B 竟然把还在健康干活的 Worker A 一脚踢飞把 `epoch` 改成了 `3`！** 造成正常任务被无故中断重跑！

```sql
-- ✅ V3 AegisOps 加固生产版（AgentRunRepository.java:102-112）：四重原子条件铁壁！
UPDATE agent_run
   SET lease_owner     = :workerId,
       lease_expire_at = :expireAt,
       next_trigger_at = NULL,
       epoch           = epoch + 1,
       updated_at      = :now
 WHERE run_id = :runId
   AND epoch  = :expectedEpoch                                           -- 条件 1：乐观锁防并发同时抢占
   AND status NOT IN ('COMPLETED', 'CANCELLED', 'FAILED', 'WAITING_APPROVAL') -- 条件 2：终态/审批挂起态禁止抢占
   AND (lease_expire_at IS NULL OR lease_expire_at <= :now)              -- 条件 3：★ 只有无主或租约真正过期才允许接管！
```

---

## 三、完整源码逐行精读

### 3.1 租约抢占与守护心跳续期：`LeaseManager.java`（全量核心代码 L31–L121）

```java
@Component
public class LeaseManager {

    private final AgentRunRepository runRepository;
    private final String workerId;                         // 本 JVM 实例唯一标识（如 worker-7f8e9a12）
    private final Duration leaseDuration;                  // 默认租约时长：15,000 ms (15 秒)
    private final long renewIntervalMs;                    // 默认续期间隔：5,000 ms (每 5 秒续期一次，1/3 租约原则！)
    private final ScheduledExecutorService heartbeatScheduler;

    public LeaseManager(
            AgentRunRepository runRepository,
            @Value("${aegis.runtime.lease-duration-ms:15000}") long leaseDurationMs,
            @Value("${aegis.runtime.lease-renew-interval-ms:5000}") long renewIntervalMs
    ) {
        this.runRepository = runRepository;
        this.workerId = "worker-" + UUID.randomUUID().toString().substring(0, 8);
        this.leaseDuration = Duration.ofMillis(leaseDurationMs);
        this.renewIntervalMs = renewIntervalMs;
        // ① 单线程守护定时调度器：专门负责给本节点当前所有在途任务发极轻量的 renewLease 心跳
        this.heartbeatScheduler = Executors.newSingleThreadScheduledExecutor(r -> {
            Thread t = new Thread(r, "aegis-lease-heartbeat");
            t.setDaemon(true);                             // ★ 必须设为守护线程，防止 JVM 关闭时被心跳线程卡死退不出！
            return t;
        });
    }

    public Optional<LeaseHandle> tryClaimAs(String runId, long expectedEpoch, String customWorkerId) {
        // ② 原子 CAS 抢占租约并把 DB 里的 epoch 递增为 expectedEpoch + 1
        Optional<Long> claimedEpoch = runRepository.tryClaimLease(runId, expectedEpoch, customWorkerId, leaseDuration);
        if (claimedEpoch.isEmpty()) {
            return Optional.empty();                       // 抢占落败（已被健康节点持有或状态已变），礼貌返回 empty
        }
        long epoch = claimedEpoch.get();
        AtomicBoolean active = new AtomicBoolean(true);

        // ③ ★ 看门狗（WatchDog）后台定时续期：每 5 秒把 lease_expire_at 往后推 15 秒！
        //    即使大模型思考长达 60 秒，只要本节点还活着、没发生长 GC，租约就永远不会过期！
        ScheduledFuture<?> future = heartbeatScheduler.scheduleAtFixedRate(() -> {
            if (!active.get()) {
                return;
            }
            try {
                // ④ renewLease SQL 强校验 WHERE run_id=? AND epoch=? AND lease_owner=?
                boolean renewed = runRepository.renewLease(runId, epoch, customWorkerId, leaseDuration);
                if (!renewed) {
                    // ⑤ 一旦续期返回 false（说明已被别人抢走或任务已结束），立刻自我停机不再发无效 SQL！
                    active.set(false);
                }
            } catch (Exception ex) {
                // ⑥ ★ 绝不能让异常逃出 scheduleAtFixedRate！
                //    JDK 规范：ScheduledExecutorService 的定时任务一旦抛出未捕获异常，后续所有周期调度会被静默永久取消！
                log.warn("[LeaseManager] Heartbeat renew failed for run={} epoch={}: {}", runId, epoch, ex.getMessage());
            }
        }, renewIntervalMs, renewIntervalMs, TimeUnit.MILLISECONDS);

        return Optional.of(new LeaseHandle(runId, epoch, customWorkerId, active, future));
    }

    // ⑦ ★ 实现 AutoCloseable：配合 HybridAgentEngine 的 try (LeaseHandle lease = ...) 自动关闭！
    public static final class LeaseHandle implements AutoCloseable {
        ...
        @Override
        public void close() {
            active.set(false);
            heartbeatFuture.cancel(false); // false = 不粗暴中断正在执行的 SQL，等该次结束即彻底停止后续调度
        }
    }
}
```

---

### 3.2 受 Fencing Token 保护的状态转移与步骤落盘

#### ① 主表状态原子推进：`AgentRunRepository.transitionStatusFenced()`（L197–L246）
```java
public void transitionStatusFenced(
        String runId, long expectedEpoch, RunStatus fromStatus, RunStatus toStatus,
        String currentNode, int currentStep, int tokensUsed,
        String terminationReason, String resultJson, Instant nextTriggerAt, boolean clearLease
) {
    // ① 第一关（Java 内存）：校验是否符合 RunStatus 有向状态图
    if (!fromStatus.canTransitionTo(toStatus)) {
        throw new IllegalStateException("Illegal RunStatus transition: " + fromStatus + " -> " + toStatus);
    }
    Instant now = Instant.now();
    // ② 第二关（MySQL 原子 CAS）：三条 WHERE 条件缺一不可！
    int updated = jdbc.sql("""
            UPDATE agent_run
               SET status = :toStatus,
                   current_node = :currentNode,
                   current_step = :currentStep,
                   tokens_used = :tokensUsed,
                   termination_reason = :terminationReason,
                   result_json = :resultJson,
                   next_trigger_at = :nextTriggerAt,
                   lease_owner = CASE WHEN :clearLease THEN NULL ELSE lease_owner END,
                   lease_expire_at = CASE WHEN :clearLease THEN NULL ELSE lease_expire_at END,
                   updated_at = :now
             WHERE run_id = :runId
               AND epoch  = :expectedEpoch      -- ★ Fencing Token 围栏校验！过期节点直接 updated = 0！
               AND status = :fromStatus         -- ★ 当前态二次防御！
            """)
            ...
            .update();

    if (updated == 0) {
        // ③ 一旦影响 0 行，立抛 StaleEpochException！老节点瞬间熔断退出！
        throw new StaleEpochException(runId, expectedEpoch,
                "transitionStatus(" + fromStatus + "->" + toStatus + ")");
    }
}
```

#### ② 步骤表写入前的围栏保护：`AgentStepLogRepository.markSucceededFenced()`（L139–L174）
```java
@Transactional
public void markSucceededFenced(String runId, int stepSeq, String subKey, long expectedEpoch, ...) {
    // ① 写步骤结果前，先核验 agent_run 主表当前的 epoch 是否还是我手里的这一代！
    if (!runRepository.verifyEpoch(runId, expectedEpoch)) {
        throw new StaleEpochException(runId, expectedEpoch, "markStepSucceeded(" + stepSeq + ":" + subKey + ")");
    }
    // ② 核验通过才落盘 SUCCEEDED 与结果缓存
    jdbc.sql("""
            UPDATE agent_step_log
               SET epoch = :epoch, exec_status = 'SUCCEEDED', result_ref = :resultRef,
                   prompt_tokens = :promptTokens, completion_tokens = :completionTokens,
                   latency_ms = :latencyMs, error_message = NULL, updated_at = :now
             WHERE run_id = :runId AND step_seq = :stepSeq AND sub_key = :subKey
            """).update();
}
```

---

## 四、沙盘推演：模拟 Worker A 脑裂被 Worker B 合法接管全过程

| 时刻 | MySQL `agent_run` 行实时快照 | 发生的事件 | 结果 |
| :---: | :--- | :--- | :--- |
| **t=0s** | `status=CREATED, epoch=1, owner=NULL, expire=NULL` | 任务创建落盘 | 初始无主 |
| **t=0.1s** | `status=TRIAGING, epoch=2, owner=worker-A, expire=t+15s` | Worker A 调 `tryClaim("run-1", 1)` 成功 | A 拿到 `epoch=2` 房卡 |
| **t=2s** | `status=TRIAGING, epoch=2, owner=worker-A, expire=t+15s` | Worker B 收到重复消息调 `tryClaim("run-1", 2)` | `expire > now` → 返回 **`Optional.empty()`**，A 不被打扰！ |
| **t=16s** | `status=TRIAGING, epoch=2, owner=worker-A, expire=t+15s` | A 发生 20s Full GC 未能续期，`expire <= now` | 租约实质过期 |
| **t=16.5s** | `status=TRIAGING, epoch=3, owner=worker-B, expire=t+31.5s` | Reconciler 触发 B 调 `tryClaim("run-1", 2)` | `expire <= now` → 抢占成功！**`epoch` 跃升为 `3`** |
| **t=22s** | `status=INVESTIGATING, epoch=3, owner=worker-B` | A 醒来拿旧 `epoch=2` 调 `transitionStatusFenced` | SQL `WHERE epoch=2` 影响 **0 行** → 抛 **`StaleEpochException`**，A 立刻退出！ |

---

## 五、小白看源码必卡 5 问（FAQ）

1. **Q：为什么租约时长配 15 秒，心跳续期间隔配 5 秒（恰好是 1/3）？**  
   **A**：这是分布式系统里的经典 **“1/3 租约续期原则”**（Redisson WatchDog 默认 30s 租约每 10s 续期也是 1/3）：留出 **2 次重试容错窗口**！如果某一次 5s 心跳刚好遇到网络抖动或 DB 短暂慢查询失败，还有 10s 余量等下一次心跳补救，不会轻易误判宕机；而真宕机时最多 15s 就能被 Reconciler 发现接管。

2. **Q：`LeaseManager` 为什么用单线程 `Executors.newSingleThreadScheduledExecutor`，万一这台节点同时跑 32 个任务，1 个心跳线程够用吗？**  
   **A**：完全绰绰有余！每次 `renewLease` 只是一条按主键 `PRIMARY KEY (run_id)` 更新的 1ms SQL。32 个任务每 5 秒才发 32 次，平均每秒仅 6.4 次主键更新，单线程占用的时间不到 1%，反而避免了开一堆定时线程池浪费 OS 线程。

3. **Q：既然 `HybridAgentEngine` 退出时 `try-with-resources` 会关掉心跳，那为什么 `finishRun()` 里还要专门传 `clearLease = true` 把 DB 里的 `lease_owner` 和 `lease_expire_at` 设为 `NULL`？**  
   **A**：① 对于终态（`COMPLETED/FAILED/CANCELLED`），清空租约字段让表数据干净明了；② 对于 `WAITING_APPROVAL` 或 `parkForDelayedRetryFenced`（延迟泊车），**必须清空 `lease_expire_at = NULL`**，否则 15 秒后 Reconciler 的 `findExpiredActiveRuns` 扫到 `lease_expire_at <= now` 会误以为任务崩溃了而错误拉起！

4. **Q：如果 Worker A 发生 GC 暂停醒来，在调用外部 LLM 或 MCP 接口之前就怎么拦截？**  
   **A**：回忆 `WriteAheadStepExecutor`（下课 05C 详讲）！每次调外部 LLM 或 MCP **之前**，都会先执行 `stepLogRepo.upsertDispatchingFenced(..., epoch)` 核验一遍 `epoch`！所以醒来的 Worker A 甚至连外部 LLM/MCP 都没机会发起调用，直接就在落 `DISPATCHING` 时被 `StaleEpochException` 拦死了！

5. **Q：`LeaseManager.tryClaimAs` 为什么要多提供一个允许传入 `customWorkerId` 的重载方法？**  
   **A**：纯粹为了**可测试性（Testability）**！在单进程集成测试 `DurableExecutionIntegrationTest` 里，通过传 `"worker-A"` 和 `"worker-B"` 两个不同的自定义 ID，无需启动两台物理机就能 100% 精准复现多节点并发争抢租约和脑裂拦截！

---

## 六、IDEA 逐行 Debug 作业 + 面试升华

### 动手 Debug 实操
1. 打开 `DurableExecutionIntegrationTest.java`，找到验证脑裂 `StaleEpochException` 的测试方法，在 `AgentRunRepository.java:101`（`tryClaimLease`）和 `AgentRunRepository.java:242`（`updated == 0` 抛 `StaleEpochException`）打断点；
2. Debug 运行：观察 Worker A 抢占成功后 `epoch=2` → 模拟租约过期后 Worker B 抢占成功 `epoch=3` → Worker A 拿着 `epoch=2` 调 `transitionStatusFenced` 精准落入 L242 抛 `StaleEpochException`！

### ⚠️ 当前短板
- `AgentStepLogRepository` 里 `verifyEpoch`（`SELECT`）与随后的 `UPDATE agent_step_log` 之间存在极微秒级的 TOCTOU（检查与使用时间差）并发窗口（主表 `agent_run` 的单条 SQL CAS 无此问题）。

### 📌 生产延伸
- 在 MySQL 8 中将 `verifyEpoch` 升级为 `SELECT epoch FROM agent_run WHERE run_id = :runId FOR SHARE`（行级共享锁），在微事务提交前锁住主表该行的 `epoch` 不被并发修改，彻底消除哪怕 1 微秒的跨表并发窗。

### 💬 一句话面试话术
> **“单纯靠分布式锁防不住 JVM Full GC 复活的老节点脑裂写脏；我们在 MySQL 层实现了租约 + 1/3 周期看门狗守护心跳 + 单调递增 `epoch` Fencing Token，抢占时强校验 `(lease_expire_at IS NULL OR lease_expire_at <= :now)` 杜绝踢掉健康节点，后续所有状态转移和步骤落盘 SQL 全带 `epoch` 围栏，过期写入直接影响 0 行抛 `StaleEpochException` 强制熔断。”**
