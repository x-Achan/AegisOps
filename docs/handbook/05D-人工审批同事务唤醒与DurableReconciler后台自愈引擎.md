# 05D - Human-in-the-Loop 人工审批同事务唤醒与 `DurableReconciler` 后台自愈引擎

> **所属卷**：第三卷 · MySQL 持久化内核、Redis 高阶治理与异步安全底座  
> **阅读难度**：★★★☆☆（吃透广义 OutBox 事务一致性、毫秒截断真坑与 4 大自愈巡检）  
> **前置阅读**：[05C-确定性增量Replay与R1崩溃窗口Write-Ahead自愈全拆解.md](./05C-确定性增量Replay与R1崩溃窗口Write-Ahead自愈全拆解.md)

---

## 本课源码定位导航表

| 涉及文件（相对仓库根目录） | 核心类 | 关键方法 | 起止行号 |
| :--- | :--- | :--- | :---: |
| `aegis-runtime/src/main/java/com/aegisops/runtime/controller/ApprovalController.java` | 审批 REST 接口 | `approve()` / `reject()` / `getApproval()` | L1–L43 |
| `aegis-runtime/src/main/java/com/aegisops/runtime/durable/HumanApprovalService.java` | 人工审批服务 | `markApprovedInTx()` / `approveAndResume()` / `reject()` | L1–L112 |
| `aegis-runtime/src/main/java/com/aegisops/runtime/persistence/AgentApprovalRepository.java` | 审批表访问层 | `decideAtomic()` / `findExpiredPending()` | L92–L130 |
| `aegis-runtime/src/main/java/com/aegisops/runtime/persistence/AgentRunRepository.java` | 主表审批切态 | `transitionFromWaitingApproval()` | L252–L273 |
| `aegis-runtime/src/main/java/com/aegisops/runtime/durable/DurableReconciler.java` | 后台自愈对账引擎 | `scheduledSweep()` / 4 大巡检 / `reconcileRunBudgetFromDb()` / `dispatchOrResume()` | L1–L221 |

---

## 一、零基础通识课：为什么人工审批唤醒是个隐藏极深的分布式一致性难题？

当运维 SRE 在控制台上点击 **“Approve（批准回滚）”** 按钮时，系统要干 **3 件事**：
1. 把 `agent_approval` 表里的审批单从 `PENDING` 改成 `APPROVED`；
2. 把 `agent_run` 表里的任务状态从 `WAITING_APPROVAL` 改成 `RESUMING`；
3. 唤醒 `HybridAgentEngine.resume(runId)` 真正去执行回滚！

**现在想想，如果不小心拆成两段独立操作会怎么崩？**
- **❌ 坑 1（两张表不在同一事务）**：刚改完 `agent_approval = APPROVED` 进程就崩了，`agent_run` 还停在 `WAITING_APPROVAL`！结果审批单显示“已批准”，任务却永远死在原地没人管！
- **❌ 坑 2（两个运维同时点 Approve，或者 Approve 与 Reject 并发撞车）**：如果审批单更新 SQL 不带 `WHERE decision = 'PENDING'`，可能被审批两次或批准/驳回互相覆盖！
- **❌ 坑 3（事务提交完、准备调 `engine.resume()` 的瞬间进程宕机）**：内存唤醒信号丢了怎么办？
  - **衔接《知光社区》的 `OutBox模式.md`**：在这里，**`agent_run.status = 'RESUMING'` 本身就是一张广义 OutBox 发件箱表！** 只要 `agent_approval` 和 `agent_run` 在同一个 MySQL 事务里原子提交成功，哪怕下一毫秒服务器断电，5 秒后 `DurableReconciler` 定时扫表捞出所有滞留的 `RESUMING` 任务自动唤醒，实现 **100% 不丢唤醒！**

---

## 二、完整源码逐行精读

### 2.1 同事务审批批准与驳回：`HumanApprovalService.java`（L54–L111）

```java
// ① 批准并立即尝试同步恢复
public DiagnosisReport approveAndResume(String approvalId, String approver, String comment) {
    // 先在极短本地事务内原子提交状态（事务内绝不执行任何网络 I/O！）
    String runId = markApprovedInTx(approvalId, approver, comment);
    // 事务提交后再去执行耗时数秒的回滚与二次巡检（即使这里瞬间宕机，Reconciler 5 秒后照样兜底捞起！）
    return engine.resume(runId);
}

// ② ★ 同事务原子更新两张表（AgentApproval + AgentRun）
public String markApprovedInTx(String approvalId, String approver, String comment) {
    return transactionTemplate.execute(status -> {
        AgentApprovalEntity approval = approvalRepo.findById(approvalId)
                .orElseThrow(() -> new IllegalArgumentException("Approval not found: " + approvalId));

        // 原子条件：WHERE approval_id = :approvalId AND decision = 'PENDING'
        // 并发双点 Approve / 或刚超时变 EXPIRED 时，updated == 0 立刻拒绝，杜绝重复审批！
        boolean decided = approvalRepo.decideAtomic(approvalId, ApprovalDecision.APPROVED, approver, comment);
        if (!decided) {
            throw new IllegalStateException("Approval [" + approvalId + "] is no longer PENDING (current=" + approval.decision() + ")");
        }

        // 原子条件：WHERE run_id = :runId AND status = 'WAITING_APPROVAL'
        // 若失败抛异常，Spring TransactionTemplate 自动回滚上面那条 approval 更新，两张表严格同生共死！
        boolean transitioned = runRepo.transitionFromWaitingApproval(
                approval.runId(), RunStatus.RESUMING, "APPROVED_BY_" + approver
        );
        if (!transitioned) {
            throw new IllegalStateException("Run [" + approval.runId() + "] is not in WAITING_APPROVAL state");
        }
        return approval.runId();
    });
}

// ③ 驳回审批并补发终态事件（Deep Review P1-6 加固！）
public DiagnosisReport reject(String approvalId, String approver, String comment) {
    String runId = transactionTemplate.execute(status -> {
        AgentApprovalEntity approval = approvalRepo.findById(approvalId)
                .orElseThrow(() -> new IllegalArgumentException("Approval not found: " + approvalId));
        if (!approvalRepo.decideAtomic(approvalId, ApprovalDecision.REJECTED, approver, comment)) {
            throw new IllegalStateException("Approval [" + approvalId + "] is no longer PENDING");
        }
        if (!runRepo.transitionFromWaitingApproval(approval.runId(), RunStatus.CANCELLED, "REJECTED_BY_" + approver)) {
            throw new IllegalStateException("Run [" + approval.runId() + "] is not in WAITING_APPROVAL state");
        }
        return approval.runId();
    });

    // ★ P1-6 加固细节：驳回事务提交后，必须在事务外主动补发 RUN_CANCELLED SSE 与 Trace 事件！
    //   删掉这两段会出什么问题？
    //   前端控制台正连着 /api/v1/runs/{runId}/stream 等进度，收不到 RUN_CANCELLED 就永远傻挂着不关闭 SSE 连接，
    //   而且计费统计管道也漏掉了这笔被取消任务的审计事件！
    AgentRunEntity run = runRepo.findById(runId)
            .orElseThrow(() -> new IllegalStateException("Run missing after reject: " + runId));
    String reason = "REJECTED_BY_" + approver;
    ssePublisher.publish(runId, run.epoch(), "RUN_CANCELLED",
            "{\"status\":\"CANCELLED\",\"terminationReason\":\"" + reason + "\"}");
    tracePipeline.publish(new AgentTraceEvent(
            runId, run.incidentFingerprint(), "RUN_CANCELLED", RunStatus.CANCELLED.name(),
            0, 0, 0L, reason, Instant.now()
    ));

    return engine.findRun(runId).orElseThrow();
}
```

### 2.2 亲踩过的 `TIMESTAMP(3)` 毫秒进位抢锁竞态：`transitionFromWaitingApproval()`（`AgentRunRepository.java:252-273`）

```java
public boolean transitionFromWaitingApproval(String runId, RunStatus targetStatus, String reason) {
    Instant now = Instant.now();
    int updated = jdbc.sql("""
            UPDATE agent_run
               SET status = :targetStatus,
                   current_node = :targetStatus,
                   epoch = epoch + 1,           -- ① 递增 Fencing Token，彻底隔离审批挂起前的任何旧节点
                   lease_owner = NULL,          -- ② ★ 必须置 NULL！
                   lease_expire_at = NULL,      -- ③ ★ 必须置 NULL！（绝不能写成 Timestamp.from(now)！）
                   next_trigger_at = NULL,
                   termination_reason = :reason,
                   updated_at = :now
             WHERE run_id = :runId
               AND status = 'WAITING_APPROVAL'
            """)
            ...
            .update();
    return updated == 1;
}
```
> **为什么 ③ 写成 `Timestamp.from(now)` 会在高并发/测试中偶发失败？**
> 我们在写自动化测试时亲手踩中过这个神坑：Java 的 `Instant.now()` 是微秒/纳秒精度（如 `01:02:03.123600`），写入数据库 `TIMESTAMP(3)` 时被四舍五入进位成了 `01:02:03.124`；下一微秒（`01:02:03.123800`）紧接着调 `engine.resume(runId)` → `tryClaimLease` 检查 `lease_expire_at <= :now`（`.124 <= .1238`），**竟然判为 `false` 抢锁失败！** 直接把 `lease_expire_at = NULL` 后，`tryClaimLease` 走 `lease_expire_at IS NULL` 分支，**零时钟竞态 100% 瞬时抢占成功！**

---

### 2.3 后台自愈对账引擎：`DurableReconciler.java`（全量 4 大巡检 + 2 项加固 L82–L220）

```java
// ① 每 5 秒触发一次后台巡检（注意传参 true = 异步派发！）
@Scheduled(fixedDelayString = "${aegis.runtime.reconciler-interval-ms:5000}")
public void scheduledSweep() {
    if (!enabled) return;
    sweepInternal(true);
}

// ② 同步入口（传参 false），专为确定性集成测试设计：调完 sweepOnce() 立刻就能断言数据库已经恢复完成！
public SweepStats sweepOnce() {
    return sweepInternal(false);
}

private SweepStats sweepInternal(boolean asyncDispatch) {
    int expiredCount     = expireTimedOutApprovals();          // 巡检 1：超时未审的 PENDING 审批单 -> EXPIRED + CANCELLED + 补发 SSE
    int recoveredLeases  = recoverExpiredLeases(asyncDispatch);// 巡检 2：租约过期的活跃任务（Worker kill -9）-> 预算对账 + 重新接管
    int recoveredDelayed = recoverDueDelayedRuns(asyncDispatch);// 巡检 3：到达 next_trigger_at 的限流泊车任务（兜底 Redis ZSet 重启！）
    int resumedCount     = resumeStrandedRuns(asyncDispatch);  // 巡检 4：滞留的 RESUMING 任务（审批事务提交后唤醒丢失兜底！）
    return new SweepStats(recoveredLeases, recoveredDelayed, resumedCount, expiredCount);
}
```

重点看最末尾的两个工程含金量极高的加固方法（L198–L220）：
```java
// ③ ★ Review R3 闭环：崩溃恢复前以 MySQL agent_step_log 真实累计消耗校准 Redis Budget！
//    解决场景：老 Worker 刚调完 Redis tpm_rpm_reserve 预扣 800 Token 就 kill -9 崩溃，没机会调 reconcile 退还！
//    恢复时从 MySQL step_log 汇总真正跑完的 Token 数覆盖写回 Redis，彻底消除崩溃预扣账目泄漏！
private void reconcileRunBudgetFromDb(String runId) {
    int authoritativeTokens = 0;
    for (AgentStepLogEntity step : stepLogRepo.findAllByRunId(runId)) {
        authoritativeTokens += step.promptTokens() + step.completionTokens();
    }
    tokenRateLimiter.syncRunBudgetFromDb(runId, authoritativeTokens);
}

// ④ ★ P1-8 非阻塞异步派发加固：
//    以前老版本直接在 @Scheduled 单线程里同步调 engine.resume(runId)！
//    只要有 1 个恢复任务调大模型卡住 15 秒，整个 Spring @Scheduled 定时池就会被堵死，其余 3 项巡检全部停摆！
//    加固后：线上定时扫表优先发回 Kafka Topic 削峰；若未开 Kafka，提交给 ioVirtualExecutor 虚拟线程异步跑！
private void dispatchOrResume(AgentRunEntity run, boolean asyncDispatch) {
    if (!asyncDispatch) {
        engine.resume(run.runId());
        return;
    }
    if (dispatchProducer.dispatch(run.incidentFingerprint(), run.runId())) {
        return;
    }
    ioVirtualExecutor.submit(() -> {
        try {
            engine.resume(run.runId());
        } catch (Exception ex) {
            log.error("[Reconciler] Async resume error for run={}: {}", run.runId(), ex.getMessage());
        }
    });
}
```

---

## 三、小白看源码必卡 5 问（FAQ）

1. **Q：为什么 `HumanApprovalService` 里用的是编程式事务 `TransactionTemplate`，而不是更常见的声明式注解 `@Transactional`？**  
   **A**：① 避免**同类中 `this.markApprovedInTx()` 自调用导致 Spring AOP 代理失效**的经典面试大坑！（如果在 `approveAndResume()` 里直接调同一个类带 `@Transactional` 的 `markApprovedInTx()`，事务根本不会生效！）；② 编程式事务可以极其精准地把事务边界锁死在那 2 条 1ms SQL 里，绝对不会把后面耗时几秒的 `engine.resume()` 和 `ssePublisher.publish()` 误卷进数据库事务！

2. **Q：`expireTimedOutApprovals()`（L165）里，如果第 15 分钟刚好超时、且运维人员也在同一毫秒点了 Approve，会冲突吗？**  
   **A**：完全不会写乱！因为双方都调用 `approvalRepo.decideAtomic(...)`（`WHERE approval_id = ? AND decision = 'PENDING'`），MySQL InnoDB 行锁保证**严格只有一方能拿到 `updated == 1`**！如果审批先赢，Reconciler 看到 `updated == false` 就默默跳过；如果 Reconciler 先赢，运维人员界面立刻收到“审批单已过期”的清晰提示。

3. **Q：为什么 `DurableReconciler` 扫表 SQL 都加了 `LIMIT 20`？**  
   **A**：防止故障大爆发时，单次定时巡检一口气 `SELECT` 出几万行打爆 JVM 堆内存和数据库连接；每次按过期时间最早优先（`ORDER BY ... ASC LIMIT 20`）分批匀速消化。

4. **Q：为什么 `DurableReconciler` 要专门留一个 `recoverDueDelayedRuns()`（扫 MySQL `next_trigger_at`），不是已经有 Redis ZSet 延迟队列了吗？**  
   **A**：**双保险容灾思维！** Redis ZSet 负责毫秒级精确高频弹出（主路径），但 Redis 是内存存储，万一运维重启 Redis 或触发 AOF 丢失了几秒数据，MySQL `agent_run.next_trigger_at` 作为持久化真相源会在 5 秒内把漏掉的泊车任务 100% 捞回来，确保永不丢重试！

5. **Q：如果 `approveAndResume()` 提交完事务后，立刻准备调 `engine.resume(runId)`，刚好此时 `DurableReconciler` 的 5 秒定时任务也扫到了这条 `RESUMING`，会不会执行两次回滚？**  
   **A**：绝不会！双方同时进入 `engine.resume(runId)` 后都要先抢 `leaseManager.tryClaim(runId, epoch)`——MySQL 单条原子 CAS 保证**严格只有 1 个线程抢占成功把 `epoch + 1`**，另一方收到 `Optional.empty()` 礼貌退让！

---

## 四、IDEA 逐行 Debug 作业 + 面试升华

### 动手 Debug 实操
1. 打开 `DurableExecutionIntegrationTest.java`，在 `HumanApprovalService.java:60`（`markApprovedInTx`）和 `DurableReconciler.java:165`（`expireTimedOutApprovals`）打断点；
2. Debug 运行审批批准、审批驳回和审批超时 3 个用例，亲眼核对：审批单 `PENDING -> EXPIRED`、任务 `WAITING_APPROVAL -> CANCELLED`、`ssePublisher` 补发 `RUN_CANCELLED` 的完整闭环！

### ⚠️ 当前短板
- 多节点部署时，每台节点的 `DurableReconciler` 定时巡检都会查询到同一批前 20 条记录（靠 `tryClaimLease` 保证安全但存在多余争抢）。

### 📌 生产延伸
- 结合 MySQL 8 `SELECT ... FOR UPDATE SKIP LOCKED` 或接入 ShedLock / XXL-JOB 分布式调度中心，实现多节点零争抢分片巡检。

### 💬 一句话面试话术
> **“人工审批唤醒用编程式 `TransactionTemplate` 在同一 1ms 短事务内原子更新 `agent_approval` 和 `agent_run(RESUMING)`，既规避 `@Transactional` 同类自调用失效和长事务风险，又将 `lease_expire_at` 置 `NULL` 绕开了 `TIMESTAMP(3)` 毫秒进位抢锁竞态；配合 `DurableReconciler` 非阻塞异步巡检 4 类异常态（过期租约、到期泊车、滞留审批、超时审批）并用 MySQL 真实消耗校准 Redis Budget，实现了全链路零丢单自愈。”**
