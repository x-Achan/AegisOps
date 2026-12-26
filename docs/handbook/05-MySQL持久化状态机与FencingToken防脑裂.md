# 第 05 章：MySQL 持久化状态机与 Fencing Token 防脑裂

> **所属卷**：第三卷 · 持久化运行时与高并发基础设施  
> **对应源码**：`V1__init_schema.sql`、`AgentRunRepository.java`、`AgentStepLogRepository.java`、`LeaseManager.java`、`WriteAheadStepExecutor.java`、`HumanApprovalService.java`、`DurableReconciler.java`  
> **前置阅读**：[04-安全护轨PolicyGuard与Canonical幂等.md](./04-安全护轨PolicyGuard与Canonical幂等.md)

---

## 1. 本章学习目标与知识衔接

本章是整个 AegisOps 项目含金量最高的“硬核后端壁垒”之一。市面上 90% 的简历 Agent 项目都是**纯内存态**——一旦服务发版重启、容器 OOM、或人工审批挂起 10 分钟，任务上下文全部灰飞烟灭，要么从头再烧一遍大模型 Token，更可怕的是可能把刚回滚过的线上版本**再回滚一次**。

学完本章，你将彻底吃透工业级 **Durable Execution（持久化执行，对标 Temporal / DBOS 思想）** 的 Java + MySQL 完整落地：
1. 为什么用 **MySQL 4 张核心表**（`agent_run` / `agent_checkpoint` / `agent_step_log` / `agent_approval`）就能撑起完整的持久化状态机与增量 Replay；
2. **分布式租约（Lease）+ 心跳续期 + 单调递增 Fencing Token（`epoch`）** 如何从数据库底层彻底根治 GC 暂停导致的“脑裂写脏”；
3. **Write-Ahead Intent（预写意图）+ 下游状态反查** 如何封死分布式系统中最致命的 **R1 崩溃窗口**（“外部回滚已生效，本地还没来得及提交就 `kill -9`”）；
4. **Human-in-the-Loop（人工审批）** 如何通过同一事务原子切换状态，并由后台 `DurableReconciler` 兜底一切异常滞留与预算泄漏。

### 与《知光知识分享社区》的知识衔接

| 维度 | 《知光社区》里的做法 | AegisOps 里的演进与跃迁 |
| :--- | :--- | :--- |
| **事务一致性** | 本地事务 + OutBox 事务发件箱（保证 DB 与 MQ 最终一致） | **短事务 + 严禁事务内网络 I/O** + 审批同事务切换 `RESUMING` + `DurableReconciler` 扫表兜底（本质是广义 OutBox） |
| **并发防写脏** | 乐观锁 `version = version + 1` 或 Redis 分布式锁 | **MySQL 租约 + 心跳 + `epoch` Fencing Token**：连跨节点长 GC 暂停导致的“过期锁复活写脏”都能从 SQL 层原子拒杀 |
| **防重与恢复** | 唯一索引拦截重复插入 | **`(run_id, step_seq, sub_key)` 分支级确定性增量 Replay** + **Write-Ahead `DISPATCHING -> SUCCEEDED` 两阶段防双写** |

---

## 2. 前置零基础补课

### 2.1 什么是 Durable Execution（持久化执行）与增量 Replay？

把它想象成**玩魂类单机游戏里的“篝火自动存档”**：
- **内存态 Agent（无存档）**：你打了 30 分钟连过 3 个小 Boss（调了 2 次 MCP、烧了 2 轮大模型、花了 6000 Token），在打第 4 个 Boss 时电脑突然断电（Pod 被 `kill -9`）。重启后一切清零，你只能从新手村重新花钱重打。
- **Durable Execution（步步存档 + 确定性重放）**：每做完一个高成本动作（每路 MCP 工具、每轮 LLM 调用），AegisOps 立刻把结果落盘到 `agent_step_log` 并打上 `SUCCEEDED`。
  - 就算进程在 Turn 0 结束后被 `kill -9`，新接管的 Worker 节点重新从头走一遍代码逻辑时，每一步都会先查 `agent_step_log(run_id, step_seq, sub_key)`：
  - 发现这一步已经是 `SUCCEEDED`？**直接从数据库读出上次的结果秒级跳过（Replay），既不重调 MCP，也不多花 1 分钱 LLM Token！** 直到走到上次崩溃中断的那一步，才继续向前执行！

### 2.2 什么是“GC 暂停脑裂”与 Fencing Token（围栏令牌 `epoch`）？

很多同学以为“给任务加一把 15 秒过期的分布式锁就安全了”。**大错特错！** 看下面这个经典的分布式系统噩梦：

```text
时间轴    Worker A（老节点）                        MySQL (agent_run)              Worker B（新节点）
──────────────────────────────────────────────────────────────────────────────────────────────────────
t=0s     抢到锁 (租约 15s, epoch=2)               owner=A, epoch=2
t=2s     发生 20 秒 Full GC（JVM 冻结！）
t=15s    （仍在 GC 冻结中...）                      租约过期!
t=16s                                              owner=B, epoch=3  <───────────  Reconciler 触发，B 抢占租约！
t=18s                                              B 开始安全推进步骤并写库
t=22s    A 从 GC 醒来！自以为还握着锁！
         试图把过期的旧结果写进 MySQL ──[携带 epoch=2]──> WHERE epoch = 2 (实际已是 3!)
                                                   ==> 更新 0 行! 抛出 StaleEpochException!
                                                   ==> Worker A 立刻自杀退出，B 毫发无伤！
```

**通俗类比：酒店电子房卡**
- 客人 A（Worker A）办入住拿到第 `2` 代房卡（`epoch = 2`），后来超时未续住被系统退房；
- 酒店前台（MySQL）把房间租给新客人 B（Worker B），立刻把门锁版本升级为第 `3` 代（`epoch = 3`）；
- 客人 A 睡醒后拿着旧卡（`epoch = 2`）来刷门，门锁一看 `2 != 3` 直接拒绝开门——这就是 **Fencing Token（围栏令牌）** 的本质：**不是靠调用方自觉，而是由底层存储（MySQL）凭单调递增的版本号硬性拒绝一切过期写入！**

### 2.3 什么是 R1 崩溃窗口（为什么普通幂等还不够）？

高危写动作（如调用下游 `rollback_service_release` 把线上版本回滚到 `v2.4.1`）存在一个极隐蔽的崩溃窗口：
1. Worker 准备调用回滚接口；
2. HTTP 请求发出去，**下游已经成功把服务回滚了**；
3. 就在回滚响应刚发回来的瞬间（本地 MySQL 还没来得及记录“我已执行成功”），**Worker 进程突然 `kill -9` 崩溃了**！

新 Worker 接管后，看到本地没有成功记录——如果直接再调一次回滚，万一下游幂等窗口过期或状态已变就会造成二次变更灾难！
**AegisOps 的 Write-Ahead Intent 解法（两阶段 + 事后反查）**：
- **调用前**：先在本地 `agent_step_log` 写入一条 `exec_status = 'DISPATCHING'`（意图日志）+ 确定性 `idempotency_key`；
- **恢复时**：新 Worker 如果发现数据库里躺着一条 `DISPATCHING` 记录，说明上次很可能死在 R1 崩溃窗口里！**绝不盲目重放写操作，而是先调用下游只读接口 `query_action_status(idempotencyKey)` 反查**：
  - 如果下游说 `found: true`（已经回滚过了），本地直接收口标为 `SUCCEEDED`，**零二次回滚**！
  - 如果下游说 `found: false`（上次请求压根没打到下游），才安全地带着同一个 `idempotencyKey` 真正执行一次。

---

## 3. 反例推演：三种持久化设计的致命暗坑

### 场景一：在 `@Transactional` 大事务里调用大模型 / MCP

#### ❌ 反例：一把 `@Transactional` 包住整个 `diagnose()` 方法
```java
@Transactional // 灾难！
public DiagnosisReport diagnose(IncidentRequest req) {
    runRepo.insert(...);
    String llmOut = chatModel.call(prompt); // 阻塞 8 秒！一直占着数据库连接和行锁！
    stepRepo.insert(...);
}
```
- **怎么崩**：HikariCP 默认连接池只有 10~20 条连接。只要同时进来 20 个诊断请求，所有连接全被 8 秒的大模型网络等待占满，整站所有接口直接报 `HikariPool - Connection is not available`，且 MySQL 长事务导致 Undo Log 暴涨、锁等待雪崩。

#### ✅ 正解：铁律——事务内零网络 I/O
把执行拆成 **“极短 DB 写（1ms） → 事务外网络 I/O（数秒） → 极短 DB 写（1ms）”** 三段式。整个 `HybridAgentEngine` 没有任何外层 `@Transactional`，只有单次表写入或审批原子切态才用毫秒级短事务！

---

### 场景二：抢占租约忘了校验 `lease_expire_at`（我们在 Deep Review 中亲手修掉的 P0-1 真坑！）

#### ❌ 反例：只按 `epoch` 做 CAS 抢占
```sql
-- ⚠️ 危险写法！
UPDATE agent_run
   SET lease_owner = :workerId, epoch = epoch + 1
 WHERE run_id = :runId AND epoch = :expectedEpoch;
```
- **怎么崩**：假设 Kafka 重复投递了同一个 `runId`，Worker A 刚抢完租约正在健康地跑诊断（租约还有 14 秒才过期，此时 `epoch=2`）；Worker B 读到 DB 里 `epoch=2`，如果 SQL 不检查租约有没有过期，Worker B 也能一脚把健康的 Worker A 踢翻把 `epoch` 改成 `3`！结果 Worker A 跑了一半被莫名其妙打断。

#### ✅ 正解：四重原子条件守卫（`AgentRunRepository.java:102-112`）
```sql
UPDATE agent_run
   SET lease_owner = :workerId,
       lease_expire_at = :expireAt,
       next_trigger_at = NULL,
       epoch = epoch + 1,
       updated_at = :now
 WHERE run_id = :runId
   AND epoch = :expectedEpoch
   AND status NOT IN ('COMPLETED', 'CANCELLED', 'FAILED', 'WAITING_APPROVAL')
   AND (lease_expire_at IS NULL OR lease_expire_at <= :now)
```
只有**无主（`IS NULL`）或原租约真正过期（`<= :now`）**且处于可推进状态时，才允许抢占并把 `epoch + 1`！

---

### 场景三：审批唤醒写完 `lease_expire_at = now` 踩中毫秒时钟截断竞态

#### ❌ 反例：人工审批通过时把 `lease_expire_at` 设为 `Timestamp.from(now)`
- **怎么崩**：这是我们在 Phase 2→Hardening 联调中真实踩到的微秒级竞态！MySQL/H2 的 `TIMESTAMP(3)` 会对纳秒做四舍五入进位（比如 `.1236ms` 进位成 `.124ms`）。人工审批事务刚提交完，下一微秒 `engine.resume(runId)` 就进来抢租约，结果当前时间 `.1238ms < .124ms`，条件 `lease_expire_at <= :now` 竟然判为 `false`，导致审批唤醒后抢锁失败！

#### ✅ 正解：`transitionFromWaitingApproval` 直接将 `lease_owner = NULL, lease_expire_at = NULL`
见 `AgentRunRepository.java:258-261`——置为 `NULL` 后，`tryClaimLease` 的 `lease_expire_at IS NULL` 分支零延迟 100% 命中，彻底消除任何时钟精度竞态！

---

## 4. 核心架构与真实源码逐行拆解

### 4.1 MySQL 4 张核心表与索引精讲：`V1__init_schema.sql`

文件位置：`aegis-runtime/src/main/resources/db/migration/V1__init_schema.sql`（L1-L98）

```mermaid
erDiagram
    agent_run ||--o{ agent_checkpoint : "1:N 节点快照"
    agent_run ||--o{ agent_step_log : "1:N 确定性步骤与Replay缓存"
    agent_run ||--o{ agent_approval : "1:N 高危人工审批单"

    agent_run {
        VARCHAR run_id PK
        VARCHAR status "显式状态机"
        BIGINT epoch "单调递增 Fencing Token"
        VARCHAR lease_owner "当前持有Worker"
        TIMESTAMP lease_expire_at "租约过期时间"
        TIMESTAMP next_trigger_at "延迟重试唤醒时间"
        INT token_budget
        INT tokens_used
    }

    agent_checkpoint {
        BIGINT id PK
        VARCHAR run_id "uk(run_id, step_seq)"
        INT step_seq
        BIGINT epoch
        MEDIUMTEXT state_json
    }

    agent_step_log {
        BIGINT id PK
        VARCHAR run_id "uk(run_id, step_seq, sub_key)"
        INT step_seq
        VARCHAR sub_key "分支寻址键"
        VARCHAR idempotency_key "uk 64位确定性幂等键"
        VARCHAR exec_status "DISPATCHING/SUCCEEDED/FAILED"
        MEDIUMTEXT result_ref "Replay复用结果"
    }

    agent_approval {
        VARCHAR approval_id PK
        VARCHAR run_id
        VARCHAR idempotency_key "uk 防重复插单"
        VARCHAR decision "PENDING/APPROVED/REJECTED/EXPIRED"
        TEXT reason "兼容长文本理由"
        TIMESTAMP expire_at
    }
```

**4 组精心设计的索引与约束（面试必问“表结构和索引怎么设计的”）**：
1. `agent_run` 的 **`idx_agent_run_status_lease (status, lease_expire_at)`** 与 **`idx_agent_run_status_trigger (status, next_trigger_at)`**：直接命中 `DurableReconciler` 定时扫表的 `WHERE status IN (...) AND lease_expire_at <= :now ORDER BY lease_expire_at ASC LIMIT 20`，避免全表扫描与 `filesort`；
2. `agent_step_log` 的 **`uk_step_run_step_sub (run_id, step_seq, sub_key)`**：为什么不仅用 `(run_id, step_seq)`？因为阶段一 Triage 在 `step_seq = 1` 时会**并行**跑 2 个分支（`workflow:query_service_metrics` 和 `workflow:query_recent_error_logs`），必须靠第三列 `sub_key` 实现分支级精确寻址与增量重放！
3. `agent_step_log` 的 **`uk_step_idem_key (idempotency_key)`** 与 `agent_approval` 的 **`uk_approval_idem (idempotency_key)`**：把幂等约束沉底到数据库唯一索引，即使应用层出现并发竞态也绝不可能写出两条重复记录；
4. **`agent_approval.reason` 使用 `TEXT`**：真机接入 DeepSeek 实测时，大模型生成的回滚理由长达 572 字符直接撑爆了最初的 `VARCHAR(512)`，升级为 `TEXT` + 代码层 2000 字截断彻底兜底。

---

### 4.2 租约抢占与后台心跳续期：`LeaseManager.java`（L54-L121）

文件位置：`aegis-runtime/src/main/java/com/aegisops/runtime/durable/LeaseManager.java`

```java
public Optional<LeaseHandle> tryClaimAs(String runId, long expectedEpoch, String customWorkerId) {
    // 1. 去 MySQL 原子抢占租约并把 epoch 递增 +1
    Optional<Long> claimedEpoch = runRepository.tryClaimLease(runId, expectedEpoch, customWorkerId, leaseDuration);
    if (claimedEpoch.isEmpty()) {
        return Optional.empty();
    }
    long epoch = claimedEpoch.get();
    AtomicBoolean active = new AtomicBoolean(true);

    // 2. 启动后台守护心跳线程：默认租约 15s，每 5s 续期一次（类似 Redisson WatchDog 思想）
    ScheduledFuture<?> future = heartbeatScheduler.scheduleAtFixedRate(() -> {
        if (!active.get()) {
            return;
        }
        try {
            // renewLease 严格校验 WHERE run_id=? AND epoch=? AND lease_owner=?
            boolean renewed = runRepository.renewLease(runId, epoch, customWorkerId, leaseDuration);
            if (!renewed) {
                // 一旦续期返回 false，说明租约已失守或任务已终止，立刻停止无效心跳
                active.set(false);
            }
        } catch (Exception ex) {
            log.warn("[LeaseManager] Heartbeat renew failed for run={} epoch={}: {}", runId, epoch, ex.getMessage());
        }
    }, renewIntervalMs, renewIntervalMs, TimeUnit.MILLISECONDS);

    // 3. 返回实现 AutoCloseable 的 LeaseHandle，在 HybridAgentEngine 的 try-with-resources 中自动关闭心跳
    return Optional.of(new LeaseHandle(runId, epoch, customWorkerId, active, future));
}
```

---

### 4.3 确定性 Replay 与 R1 崩溃窗口自愈：`WriteAheadStepExecutor.java`

先看高危写动作的两阶段 Write-Ahead 与 R1 反查时序图：

```mermaid
sequenceDiagram
    participant W1 as Worker 1 (epoch=3)
    participant DB as MySQL (agent_step_log)
    participant MCP as 知光 MCP 靶场 (幂等账本)
    participant W2 as Worker 2 (epoch=4)

    Note over W1,MCP: 第 1 次执行（模拟命中 R1 崩溃窗口）
    W1->>DB: 1. upsertDispatchingFenced(status=DISPATCHING, idemKey=K)
    W1->>MCP: 2. rollback_service_release(version=v2.4.1, idempotencyKey=K)
    MCP-->>W1: 3. 底层真实回滚成功！(rollbackCount=1)
    Note over W1: 💥 此时本地尚未 markSucceeded，进程被 kill -9！

    Note over W2,MCP: 租约过期后 Reconciler 唤醒 Worker 2 接管
    W2->>DB: 4. findStep(runId, stepSeq, subKey) -> 发现 status=DISPATCHING!
    W2->>MCP: 5. query_action_status(idempotencyKey=K) 先反查下游！
    MCP-->>W2: 6. 返回 {"found": true, "receipt": ...}
    W2->>DB: 7. markSucceededFenced(epoch=4, status=SUCCEEDED) 直接收口！
    Note over W2,MCP: ✅ 底层总回滚次数严格为 1（零双写）！
```

对照核心源码 `WriteAheadStepExecutor.java:140-190`：

```java
public StepOutcome<String> executeWriteActionDurable(
        String runId, long epoch, int stepSeq, String subKey,
        String toolName, String rawArgsJson, String idempotencyKey,
        Function<String, String> actionInvoker,
        Function<String, String> downstreamStatusQuerier
) {
    Optional<AgentStepLogEntity> existing = stepLogRepo.findStep(runId, stepSeq, subKey);
    if (existing.isPresent()) {
        AgentStepLogEntity row = existing.get();
        // 情况 A：上次已经彻底成功落盘 -> 直接 Replay 返回历史回执
        if (row.execStatus() == StepExecStatus.SUCCEEDED) {
            return new StepOutcome<>(row.resultRef(), true, 0, 0);
        }
        // 情况 B：上次停在 DISPATCHING -> 命中 R1 崩溃窗口！先反查下游状态再决定是否执行
        if (row.execStatus() == StepExecStatus.DISPATCHING) {
            String statusJson = downstreamStatusQuerier.apply(idempotencyKey);
            if (isDownstreamActionFound(statusJson)) {
                // 下游证实已执行：只补齐本地 SUCCEEDED 状态，绝不二次触发回滚！
                stepLogRepo.markSucceededFenced(runId, stepSeq, subKey, epoch, statusJson, 0, 0, 0);
                return new StepOutcome<>(statusJson, true, 0, 0);
            }
        }
    }

    // 把确定性 idempotencyKey 注入参数 JSON，透传给下游 MCP 工具做端到端兜底幂等
    String enrichedArgs = injectIdempotencyKey(rawArgsJson, idempotencyKey);
    // 阶段一：调用下游前，先落盘 Write-Ahead DISPATCHING 意图（带 Fencing Token 校验）
    stepLogRepo.upsertDispatchingFenced(
            runId, stepSeq, subKey, epoch, StepType.TOOL_WRITE, toolName, idempotencyKey, enrichedArgs
    );

    long startNs = System.nanoTime();
    String receiptJson = actionInvoker.apply(enrichedArgs);
    long latencyMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startNs);

    // 混沌演练注入点：测试中在此精准模拟 kill -9
    crashFaultInjector.maybeCrash("WRITE_AHEAD_AFTER_MCP_BEFORE_COMMIT");

    // 阶段二：受 Fencing Token 保护落盘 SUCCEEDED
    stepLogRepo.markSucceededFenced(runId, stepSeq, subKey, epoch, receiptJson, 0, 0, latencyMs);
    return new StepOutcome<>(receiptJson, false, 0, 0);
}
```

而在 `AgentStepLogRepository.java:78-174` 中，`upsertDispatchingFenced`、`markSucceededFenced`、`markFailedFenced` 每次写库前都会在事务内先执行 `runRepository.verifyEpoch(runId, expectedEpoch)`——一旦发现当前 `epoch` 已过期，直接抛 `StaleEpochException` 回滚事务，彻底封死过期 Worker 污染步骤日志的可能。

---

### 4.4 人工审批同事务唤醒与后台自愈引擎

#### ① `HumanApprovalService.java`（L54-L111）
- **批准（`approveAndResume`）**：在 `transactionTemplate.execute(...)` 同一 MySQL 本地事务内完成两件事：
  1. `approvalRepo.decideAtomic(approvalId, APPROVED, ...)`（SQL 带 `WHERE approval_id = ? AND decision = 'PENDING'`，防并发重复审批！）；
  2. `runRepo.transitionFromWaitingApproval(runId, RESUMING, ...)`（SQL 带 `WHERE run_id = ? AND status = 'WAITING_APPROVAL'`，同时递增 `epoch` 并清空租约）。
  - 事务提交后再在事务外调用 `engine.resume(runId)`。就算事务提交后、调用 `engine.resume` 前进程崩溃了，任务已在 MySQL 里稳稳处于 `RESUMING` 态，5 秒后 `DurableReconciler` 就会自动捞起续跑！
- **驳回（`reject`）**：同一事务切为 `REJECTED` + `CANCELLED` 后，**主动补发 `RUN_CANCELLED` SSE 事件和 `TraceEventPipeline` 审计事件**（P1-6 加固修复，避免前端 SSE 连接一直傻挂着不知道任务已被驳回）。

#### ② `DurableReconciler.java`（L82-L220）的 4 大巡检与 2 项生产级加固
定时任务 `@Scheduled(fixedDelay = 5000)` 每 5 秒扫 4 类异常任务：
1. `expireTimedOutApprovals()`：审批超时的 `PENDING` 单原子切 `EXPIRED` + `CANCELLED`，并补发 `RUN_CANCELLED` SSE/Trace；
2. `recoverExpiredLeases()`：租约过期的活跃任务（Worker 宕机 / `kill -9`）自动恢复接管；
3. `recoverDueDelayedRuns()`：被限流泊车且到达 `next_trigger_at` 的任务（**即使 Redis ZSet 重启丢数据，MySQL 里的 `next_trigger_at` 依然是持久化真相源兜底！**）；
4. `resumeStrandedRuns()`：滞留的 `RESUMING` 审批通过任务（Outbox 兜底）。

**两项非常加分的工程加固（L198-L219）**：
- **Review R3 预算防泄漏对账（`reconcileRunBudgetFromDb`）**：在崩溃恢复前，汇总 MySQL `agent_step_log` 里真正已经花掉的 `prompt_tokens + completion_tokens`，覆盖写回 Redis `aegis:rl:budget:{runId}`，彻底清零上次崩溃前可能残留的预扣脏账！
- **非阻塞异步派发（`dispatchOrResume`）**：定时扫表绝不在 `@Scheduled` 单线程里同步跑耗时 10 秒的 `engine.resume()`，而是优先发回 Kafka（`dispatchProducer.dispatch`），Kafka 未开时投递给 `ioVirtualExecutor` 虚拟线程异步跑，保证每 5 秒一次的巡检永远毫秒级完成！

---

## 5. IDEA Debug 断点追踪路线

### 路线 A：亲手触发并单步跟踪“R1 崩溃窗口自愈 + 0 次双回滚”
1. **启动入口**：打开 `DurableExecutionIntegrationTest.java`，查找并 Debug 运行验证 R1 Write-Ahead 崩溃恢复的测试方法（或直接运行 `BenchmarkAndChaosSuiteTest#exp4_chaosKillRecovery10RunsZeroDuplicateLlmAndZeroDoubleRollback`，L284）。
2. **断点清单与观察点**：
   - **断点 1**：`WriteAheadStepExecutor.java:181`（`crashFaultInjector.maybeCrash("WRITE_AHEAD_AFTER_MCP_BEFORE_COMMIT")`）
     - 观察：此时 `receiptJson` 已经返回且靶场回滚计数变成 `1`，继续放行一步就会抛出 `SimulatedWorkerCrashException` 模拟进程强杀！
   - **断点 2**：`DurableReconciler.java:118`（`recoverExpiredLeases`）
     - 观察：租约过期后 Reconciler 扫出该 `runId`，先做 `reconcileRunBudgetFromDb`，再触发接管。
   - **断点 3**：`WriteAheadStepExecutor.java:157`（`row.execStatus() == StepExecStatus.DISPATCHING`）
     - 观察：新 Worker 命中 `DISPATCHING` 崩溃窗口分支，调用 `downstreamStatusQuerier.apply(idempotencyKey)` 反查下游拿到 `{"found": true}`，直接 `markSucceededFenced` 收口！

### 路线 B：验证 GC 脑裂拦截（`StaleEpochException`）
在 `DurableExecutionIntegrationTest.java` 中运行脑裂抢占测试，断点打在 `AgentRunRepository.java:242`（`updated == 0` 抛出 `StaleEpochException`），亲眼见证老 Worker 拿着过期 `epoch` 写库被 MySQL 原子挡回。

> **真实混沌压测成绩（`Exp-4`）**：10 轮 `kill -9`（5 轮 Turn 0 后强杀 + 5 轮 R1 回滚窗口强杀），恢复率 **10/10（100%）**，重复 LLM 调用 **0 次**，重复高危回滚 **0 次**！

---

## 6. 避坑与面试升华

### ⚠️ 当前短板（坦诚认知）
1. **`agent_step_log` 写前 `verifyEpoch` 存在微秒级 TOCTOU 窗口**：在 `AgentStepLogRepository.java:89`，目前先执行 `SELECT COUNT(1) FROM agent_run WHERE run_id=? AND epoch=?` 再去 `UPDATE agent_step_log`，未加 `FOR UPDATE` 共享/排他锁，极端微秒并发下存在校验通过瞬间另一个节点正好抢占的极小窗口（`agent_run` 本身的状态转移是单条 SQL 原子 CAS，无此问题）。
2. **多节点部署时 `DurableReconciler` 会重复扫同一批过期任务**：虽然由于 `tryClaimLease` 是原子 CAS 抢占不会产生数据错乱，但多节点同时扫同一批行会产生冗余争抢。
3. **单 MySQL 实例写入上限**：当前 4 表均在单库单表，适合中小规模运维任务（日均数万~数十万 Run）；若达到千万级日活需分库分表。

### 📌 生产延伸
1. **彻底闭合步骤表并发窗**：将 `verifyEpoch` 升级为 `SELECT epoch FROM agent_run WHERE run_id = :runId FOR SHARE`（MySQL 8 共享锁），在不阻塞其他只读查询的前提下锁住当前 `run_id` 的 `epoch` 行直到本短事务提交。
2. **Reconciler 分片与防重扫**：引入 `SELECT ... FOR UPDATE SKIP LOCKED`（MySQL 8 原生跳过锁行）或按 `run_id` 哈希分片 / ShedLock 抢占巡检权。
3. **冷热分离归档**：终态超过 7 天的 `agent_step_log` 与 `agent_checkpoint` 定时归档到对象存储 / ClickHouse，保持线上热表体积小、索引常驻 InnoDB Buffer Pool。

### 💬 一句话面试话术

> **Q：如果你们的 Agent 跑了一半节点突然宕机，或者 GC 暂停导致脑裂，怎么保证既不重复花钱调大模型，又不把高危回滚执行两次？**  
> **话术**：“我们基于 MySQL 4 张表自研了持久化执行状态机（Durable Execution）：每次任务抢占租约都会原子递增 `epoch` 作为 Fencing Token，所有状态转移与步骤落盘都在 SQL 层强校验 `epoch`，彻底拦截 GC 复活老节点的脑裂写脏；所有只读工具和 LLM 轮次按 `(run_id, step_seq, sub_key)` 落盘缓存，崩溃重启自动增量 Replay 做到零重复扣费；针对高危写操作，采用两阶段 Write-Ahead Intent——调用下游前先落 `DISPATCHING` 意图和确定性幂等键，恢复时发现 `DISPATCHING` 必须先调下游反查接口确认状态，在 10 轮 `kill -9` 混沌压测中实现 100% 恢复、0 次重复 LLM、0 次双回滚。”
