# 04 - Phase 2 代码解析笔记：Durable Execution 持久化内核（面向学习与面试）

> **Phase 2 核心目标**：把 Phase 1 的“内存态 Agent”升级为**生产级可恢复、防脑裂、零双写副作用的 Durable Agent Runtime**（对标 Temporal + LangGraph Checkpointer 的 Java 21 自研实现）。

---

## 一、整体持久化架构：4 张 MySQL 核心表的分工

表结构见 `aegis-runtime/src/main/resources/db/migration/V1__init_schema.sql`：

| 表名 | 职责定位 | 最核心的约束 / 字段（面试必问） |
| :--- | :--- | :--- |
| **`agent_run`** | 任务主表 & 状态真相源 | `epoch`（单调递增 **Fencing Token**）、`lease_owner` + `lease_expire_at`（分布式租约）、`status`（状态机当前态） |
| **`agent_checkpoint`** | 节点结构化快照表 | `UNIQUE(run_id, step_seq)`；仅存压缩后的结构化 `CheckpointState`，**绝不存原始大日志** |
| **`agent_step_log`** | 确定性步骤日志 & 幂等表 | `UNIQUE(run_id, step_seq, sub_key)`（**并行子分支确定性寻址**）；`UNIQUE(idempotency_key)` + `exec_status(DISPATCHING -> SUCCEEDED)`（**Write-Ahead 两阶段幂等**） |
| **`agent_approval`** | 人工审批单表（HITL） | `UNIQUE(idempotency_key)`、`decision(PENDING -> APPROVED/REJECTED/EXPIRED)`、`expire_at` |

> **贯穿全代码的铁律（Review D5）**：**绝对禁止在 `@Transactional` 数据库事务内部调用 LLM HTTP 或 MCP 网络 I/O！** 每次数据库读写都是 `< 5ms` 的微事务，避免长耗时 I/O 占死 HikariCP 连接池。

---

## 二、4 个最硬核的代码机制逐行拆解

### 1. 分布式租约与 Fencing Token 防脑裂：`LeaseManager` + `AgentRunRepository`
- **源码位置**：
  - `aegis-runtime/src/main/java/com/aegisops/runtime/durable/LeaseManager.java`
  - `aegis-runtime/src/main/java/com/aegisops/runtime/persistence/AgentRunRepository.java`
- **为什么只靠分布式锁（如 Redisson）防不住脑裂？**
  - 假设 Worker A 拿到锁开始执行任务，中途发生了 30 秒的 **Full GC（Stop-The-World）**；
  - 锁/租约到期后，Worker B 抢占接管了同一个任务；
  - 此时 Worker A 从 GC 中苏醒，它自己根本不知道锁已经过期了，继续往数据库写旧状态或调外部接口——这就是经典的 **分布式脑裂写脏**。
- **我们的解法（Fencing Token 栅栏令牌）**：
  1. 每次 Worker 抢占任务时，MySQL 执行原子 CAS：
     ```sql
     UPDATE agent_run
        SET lease_owner = :workerId, lease_expire_at = :expireAt, epoch = epoch + 1
      WHERE run_id = :runId AND epoch = :expectedEpoch
        AND status NOT IN ('COMPLETED', 'CANCELLED', 'FAILED')
     ```
     Worker A 拿到 `epoch = 2`，Worker B 抢占后数据库变成 `epoch = 3`。
  2. 之后**每一次状态转移、Checkpoint 落盘、StepLog 状态更新**都强制校验 `WHERE run_id = :runId AND epoch = :expectedEpoch`。
  3. 当苏醒的 Worker A 试图用旧 `epoch = 2` 写入时，受影响行数为 `0`，立刻抛出 **`StaleEpochException`** 强制旧 Worker 自毁！
  4. 正常执行期间，`LeaseManager` 会为每个活跃任务返回一个实现 `AutoCloseable` 的 `LeaseHandle`，在后台定时续期租约，任务结束或挂起离开 `try (...)` 块时自动取消续期定时器，零资源泄漏。

---

### 2. 崩溃恢复零重复扣费：`WriteAheadStepExecutor` 的确定性 `(step_seq, sub_key)` Replay
- **源码位置**：`aegis-runtime/src/main/java/com/aegisops/runtime/durable/WriteAheadStepExecutor.java`
- **为什么不能用“执行完成顺序”编号？**
  - 在 `TRIAGING` 阶段，我们用 `CompletableFuture` 并行调 `query_service_metrics` 和 `query_recent_error_logs`。谁先返回是不确定的！
  - 因此在扇出**之前**，主线程预先分配确定性的 `(step_seq=1, sub_key="workflow:query_service_metrics")` 和 `(step_seq=1, sub_key="workflow:query_recent_error_logs")`。
- **Replay 执行逻辑**：
  - 当 Worker 在 Turn 0 完成后被 `kill -9`，Reconciler 接管并重跑 `executeRun(runId)` 时：
    - `executeReadToolDurable` / `executeLlmTurnDurable` 先查 `agent_step_log(run_id, step_seq, sub_key)`；
    - 只要看到 `exec_status == SUCCEEDED`，**直接反序列化数据库里已保存的 `result_ref` 返回，完全跳过真实 MCP 和 LLM HTTP 调用**！
  - 在我们的测试 `shouldRecoverFromMidFlightCrashWithoutDuplicateLlmCalls` 中，Mock LLM 计数器实证：**尽管中途发生了强杀重启，整个任务总共只调用了 2 次 LLM（Turn 0 + Turn 1），零重复 Token 扣费！**

---

### 3. 封堵最凶险的 R1 崩溃窗口：两阶段 Write-Ahead Intent 写幂等
- **场景还原**：看下面这条最让资深面试官兴奋的异常时序图：

```mermaid
sequenceDiagram
    participant W1 as Worker 1 (epoch=2)
    participant DB as MySQL (agent_step_log)
    participant MCP as Action MCP (rollback_service_release)
    participant W2 as Worker 2 / Reconciler (epoch=3)

    W1->>DB: 1. Write-Ahead: 插入 DISPATCHING + 确定性 idempotencyKey
    W1->>MCP: 2. 携带 idempotencyKey 执行 rollback_service_release
    MCP-->>W1: 3. 回滚成功返回 (靶场 rollbackCount = 1)
    Note over W1: 💥 进程突然 kill -9! 还没来得及把 DB 改为 SUCCEEDED!

    Note over W2,DB: 租约到期 -> Reconciler 抢占 (epoch: 2 -> 3) 接管恢复
    W2->>DB: 4. 查 agent_step_log -> 发现处于 DISPATCHING 态!
    W2->>MCP: 5. 先不盲目重试! 调 query_action_status(idempotencyKey) 反查
    MCP-->>W2: 6. 返回 found=true (上次已成功回滚)
    W2->>DB: 7. 直接标记 SUCCEEDED (fenced by epoch=3) -> 进入 VERIFYING -> COMPLETED
    Note over MCP: ✅ 靶场真实 rollbackCount 严格等于 1 (零双回滚!)
```

- **对应源码**：`WriteAheadStepExecutor#executeWriteActionDurable()`。

---

### 4. Human-in-the-Loop 审批挂起与 Outbox/Reconciler 唤醒闭环
- **源码位置**：
  - `aegis-runtime/src/main/java/com/aegisops/runtime/durable/HumanApprovalService.java`
  - `aegis-runtime/src/main/java/com/aegisops/runtime/durable/DurableReconciler.java`
  - `aegis-runtime/src/main/java/com/aegisops/runtime/controller/ApprovalController.java`
- **关键一致性细节（Review D3）**：
  - 当 SRE 调用 `POST /api/v1/approvals/{id}/approve` 时，`HumanApprovalService#markApprovedInTx` 在**同一个 MySQL 本地事务**中原子完成两件事：
    1. `UPDATE agent_approval SET decision='APPROVED' WHERE approval_id=? AND decision='PENDING'`（防并发重复审批）；
    2. `UPDATE agent_run SET status='RESUMING', epoch=epoch+1 WHERE run_id=? AND status='WAITING_APPROVAL'`。
  - 事务提交后再触发 `engine.resume(runId)`。就算事务提交后进程瞬间崩溃没来得及唤醒，`DurableReconciler#resumeStrandedRuns()` 扫描 `status='RESUMING'` 会自动兜底接管，**100% 不会因为双写丢失导致审批卡死**！
  - 此外，`DurableReconciler#expireTimedOutApprovals()` 定期扫描超过 `expire_at` 仍未审批的 `PENDING` 单，自动置 `EXPIRED` 并将任务安全取消为 `CANCELLED`。

---

## 三、Phase 2 面试自测 5 连问（建议合上笔记口述练习）

1. **为什么有了 Redisson 分布式锁，你在持久化状态机里还要多设计一个 `epoch`（Fencing Token）？**
2. **如果你的 Agent 在调用完外部“版本回滚 API”成功返回、但还没更新本地数据库前被 `kill -9` 了，怎么保证恢复后不回滚两次？**
3. **你在 `TRIAGING` 阶段并行调用了多个诊断工具，崩溃重启 Replay 时怎么避免并行完成顺序随机导致的步骤错位？**
4. **为什么审批通过时不能“先改 MySQL 审批表，再调 HTTP/Kafka 通知 Worker”，而要把 `agent_run` 改 `RESUMING` 放进同一个事务？**
5. **为什么你严禁在 `@Transactional` 事务里调用 LLM 或 MCP 工具？**
