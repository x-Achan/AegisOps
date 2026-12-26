# 03B - `HybridAgentEngine` 787 行核心源码逐段精读

> **所属卷**：第二卷 · 自研 Agent 大脑、JDK 21 并发与安全护轨  
> **阅读难度**：★★★☆☆（全项目核心调度中枢，不跳行逐段精讲每一处边界与防御）  
> **前置阅读**：[03A-Agent编排零基础原理-ReAct循环与全链路沙盘推演.md](./03A-Agent编排零基础原理-ReAct循环与全链路沙盘推演.md)

---

## 本课源码定位导航表

| 方法名（均位于 `HybridAgentEngine.java`） | 核心职责 | 精确行号 |
| :--- | :--- | :---: |
| `diagnose()` / `createRun()` / `resume()` | 创建持久化 Run 与对外恢复入口 | L131–L169 |
| `executeRun()` | 终态短路、租约抢占、`try-with-resources` 与双路径分流 | L171–L197 |
| `executeDiagnosisFlow()` | **路径 A**：阶段一并行初筛 + 阶段二 ReAct 主循环 + 429 泊车 + 审批挂起 | L202–L398 |
| `executeApprovedActionFlow()` | **路径 B**：人工审批唤醒 → Write-Ahead 幂等回滚 → `VERIFYING` 二次巡检 | L403–L452 |
| `invokeLlmWithRateLimitAndBackpressure()` | 下沉到 Replay 内部的 TPM/RPM 预扣 + Semaphore 许可 + 异常退还 + 429 退避 | L473–L515 |
| `finishRun()` | 终态报告构造、Fenced 状态落盘、SSE 与 Kafka Trace 联动广播 | L540–L577 |
| `parseDiagnosisJson()` / `stripMarkdownCodeFence()` | 兼容真实 DeepSeek Markdown 代码块包裹的 JSON 容错解析 | L603–L639 |

---

## 一、先看全局全景：一个类为什么有两条主路径？

打开 `HybridAgentEngine.java`，最容易把新手绕晕的是：**“为什么一个任务执行入口，一会儿走 `executeDiagnosisFlow`，一会儿又走 `executeApprovedActionFlow`？”**

用一张双路径生命周期图一眼看懂：

```mermaid
flowchart LR
    Create["createRun()<br/>status=CREATED, epoch=1"] --> Exec["executeRun(runId)<br/>抢占租约 epoch+1"]
    Exec --> Judge{"status 属于审批后阶段?<br/>RESUMING / EXECUTING_ACTION / VERIFYING"}

    Judge -- "否 (CREATED / TRIAGING / INVESTIGATING)" --> PathA["路径 A: executeDiagnosisFlow()<br/>1. 并行初筛指标+日志<br/>2. ReAct 循环深挖根因"]
    PathA -- "普通只读故障" --> CompA["finishRun(COMPLETED)"]
    PathA -- "命中 L2 高危写工具" --> Wait["落盘 agent_approval<br/>finishRun(WAITING_APPROVAL)<br/>(进程退出，零内存占用!)"]

    Wait -. "几分钟后人工点 Approve<br/>DB 原子切 status=RESUMING" .-> Exec2["再次调用 resume(runId)<br/>-> executeRun(runId)"]
    Exec2 --> Judge2{"status == RESUMING!"}
    Judge2 -- "是" --> PathB["路径 B: executeApprovedActionFlow()<br/>1. Write-Ahead 幂等执行回滚<br/>2. 状态切 VERIFYING 二次健康巡检<br/>3. finishRun(COMPLETED)"]
```

**核心设计美感**：当任务挂起等待人工审批（`WAITING_APPROVAL`）时，JVM 内存里**不保留任何线程、不占任何连接**！哪怕运维工程师 10 分钟后才点批准，而且审批请求打到了另一台完全不同的集群节点上，`executeRun` 只需从 MySQL 读出 `status == RESUMING`，直接切进路径 B 接着干！

---

## 二、逐段不跳行源码精读

### 2.1 创建与入口路由：`createRun()` & `executeRun()`（L136–L197）

```java
// 【段落 1：createRun (L136-L163)】
public String createRun(IncidentRequest request) {
    // ① 生成 16 位人类可读且全局唯一的任务 ID（如 run-a1b2c3d4e5f6）
    String runId = "run-" + UUID.randomUUID().toString().replace("-", "").substring(0, 12);
    Instant now = Instant.now();
    AgentRunEntity entity = new AgentRunEntity(
            runId,
            request.fingerprint(),            // ② 服务名 + 告警组构成的去重指纹
            request.serviceName(),
            request.title(),
            toJson(request),                  // ③ 完整入参序列化落库，崩溃重启无需外部重传请求体！
            RunStatus.CREATED,                // ④ 初始状态严格为 CREATED
            "INIT",
            1L,                               // ⑤ 初始 Fencing Token epoch = 1
            null, null, null,                 // ⑥ 初始无租约持有者、无过期时间、无延迟触发时间
            request.effectiveTokenBudget(),   // ⑦ 预算护栏（默认 20000）
            0,
            request.effectiveMaxSteps(),      // ⑧ 最大步数护栏（默认 6）
            0, "v1", null, null, now, now
    );
    runRepo.insert(entity);                   // ⑨ 先落盘 MySQL！确保先有持久化真相源，再开始执行或发 Kafka
    return runId;
}

// 【段落 2：executeRun (L171-L197)】
private DiagnosisReport executeRun(String runId) {
    long startNs = System.nanoTime();
    AgentRunEntity run = runRepo.findById(runId)
            .orElseThrow(() -> new IllegalArgumentException("Run not found: " + runId));

    // ⑩ ★ 幂等短路防线：已经结束（COMPLETED/CANCELLED/FAILED）或正在等人工审批的任务，
    //    即使 Kafka 重复投递或 Reconciler 重复触发，直接从 DB 重建视图返回，绝不重复推进！
    if (run.status().isTerminal() || run.status() == RunStatus.WAITING_APPROVAL) {
        return buildReportFromDb(run);
    }

    // ⑪ ★ 分布式租约原子抢占（epoch = epoch + 1）
    Optional<LeaseManager.LeaseHandle> maybeLease = leaseManager.tryClaim(runId, run.epoch());
    if (maybeLease.isEmpty()) {
        // 抢占失败说明另一台健康 Worker 正在执行该任务 -> 优雅退让返回当前 DB 快照，绝不抛错打爆上层！
        log.info("[AegisOps] Run {} lease claim contested at epoch={}; returning current DB view", runId, run.epoch());
        return runRepo.findById(runId).map(this::buildReportFromDb)
                .orElseThrow(() -> new IllegalStateException("Run disappeared: " + runId));
    }

    // ⑫ ★ try-with-resources 极其关键！
    //    无论后面正常结束、抛 StaleEpochException、还是抛 RuntimeException，
    //    退出 try 块时自动调用 lease.close() 取消后台心跳续期定时任务，杜绝僵尸心跳线程泄漏！
    try (LeaseManager.LeaseHandle lease = maybeLease.get()) {
        long epoch = lease.epoch();           // 拿到新递增后的最新 Fencing Token（后续所有 DB 写入必带！）
        RunStatus status = run.status();

        // ⑬ 精准分流：审批已通过后的 3 个状态走路径 B，其余走路径 A
        if (status == RunStatus.RESUMING || status == RunStatus.EXECUTING_ACTION || status == RunStatus.VERIFYING) {
            return executeApprovedActionFlow(run, status, epoch, startNs);
        }
        return executeDiagnosisFlow(run, status, epoch, startNs);
    }
}
```

> **删掉哪行会出大事故？**
> - **删掉 ⑩ 的 `run.status() == RunStatus.WAITING_APPROVAL`**：万一审批等待期间收到重复消息，如果允许往下走 `tryClaim`，就会打乱审批等待状态；
> - **删掉 ⑫ 的 `try (LeaseHandle lease = ...)`**：任务抛异常退出后，后台每 5 秒续期一次的心跳线程会永远帮一个死掉的任务续租，导致 `DurableReconciler` 永远以为它还活着、永远无法恢复！

---

### 2.2 路径 A 主循环：`executeDiagnosisFlow()`（L202–L398）

为了让你零障碍吃透这 196 行，我们把它切成 **4 个完整逻辑段** 逐行标注：

#### 逻辑段 A1：阶段一状态推进 + 并行初筛 + 大日志沙箱分流（L202–L246）
```java
private DiagnosisReport executeDiagnosisFlow(AgentRunEntity run, RunStatus status, long epoch, long startNs) {
    String runId = run.runId();
    IncidentRequest request = fromJson(run.requestJson(), IncidentRequest.class);

    // ① 注意这个 if (status == RunStatus.CREATED)！
    //    为什么不能无条件执行 CREATED -> TRIAGING？
    //    因为崩溃重启时，DB 里的 status 可能已经是 TRIAGING 或 INVESTIGATING 了！
    //    若无条件切 CREATED -> TRIAGING，重启恢复会直接撞 RunStatus 非法状态转换异常！
    if (status == RunStatus.CREATED) {
        runRepo.transitionStatusFenced(
                runId, epoch, RunStatus.CREATED, RunStatus.TRIAGING,
                "TRIAGING", 1, run.tokensUsed(), null, null, null, false // clearLease=false，继续持有租约
        );
        status = RunStatus.TRIAGING;
        publishSse(runId, epoch, "TRIAGING_STARTED", Map.of("service", request.serviceName(), "title", request.title()));
    }

    // ② 确定性并行扇出：预分配固定 subKey，支持单分支崩溃增量 Replay（并发降级细节见 03C）
    String metricsArgs = toJson(Map.of("serviceName", request.serviceName()));
    String logsArgs = toJson(Map.of("serviceName", request.serviceName(), "limit", 10));
    CompletableFuture<String> metricsFuture = executeTriageBranchDurableAsync(
            runId, epoch, 1, "workflow:query_service_metrics", "query_service_metrics", metricsArgs
    );
    CompletableFuture<String> logsFuture = executeTriageBranchDurableAsync(
            runId, epoch, 1, "workflow:query_recent_error_logs", "query_recent_error_logs", logsArgs
    );

    CompletableFuture.allOf(metricsFuture, logsFuture).join();
    String metricsOut = metricsFuture.join();
    // ③ ★ 大日志保护：超 4000 字符自动送入 Docker 沙箱跑 Python Top-10 聚合（或优雅截断），防撑爆 Context 窗口！
    String logsOut = sandboxLogOffloader.offloadIfOversized(logsFuture.join());

    Set<String> seenToolSignatures = new LinkedHashSet<>(); // ④ 本次 Run 的死循环检测签名集合
    checkpointRepo.saveCheckpointFenced(
            runId, 1, epoch, "TRIAGING",
            toJson(new CheckpointState(metricsOut, logsOut, seenToolSignatures, List.of("Triage completed"), null))
    );

    // ⑤ 同样判断 status == TRIAGING 才推进到 INVESTIGATING（兼容崩溃重放！）
    if (status == RunStatus.TRIAGING) {
        runRepo.transitionStatusFenced(
                runId, epoch, RunStatus.TRIAGING, RunStatus.INVESTIGATING,
                "INVESTIGATING", 2, run.tokensUsed(), null, null, null, false
        );
        status = RunStatus.INVESTIGATING;
    }
```

#### 逻辑段 A2：ReAct 循环头部、LLM 调用与可重试限流泊车（L265–L319）
```java
    for (int turn = 0; turn < maxSteps; turn++) {
        int stepSeq = 2 + turn;
        int usedTokens = totalPromptTokens + totalCompletionTokens;
        // ① 预算硬熔断：在真正烧下一轮 Token 前检查！
        if (policyGuard.isBudgetExceeded(usedTokens, tokenBudget)) {
            return finishRun(runId, request.fingerprint(), epoch, status, RunStatus.FAILED,
                    stepSeq, totalPromptTokens, totalCompletionTokens, startNs,
                    null, null, null, null, "TOKEN_BUDGET_EXCEEDED");
        }

        List<Message> snapshotMessages = new ArrayList<>(messages);
        String stepKey = "step-" + stepSeq;
        // ② 预估本轮 Token（按当前上下文字符数 / 3 + 预留 512 输出，至少 256）供 Redis Lua 预扣
        int estimatedTokens = Math.max(256, snapshotMessages.toString().length() / 3 + 512);
        int turnIndex = turn;

        WriteAheadStepExecutor.StepOutcome<WriteAheadStepExecutor.CachedLlmTurn> llmOutcome;
        try {
            // ③ ★ 关键架构演进（P1-5 加固）：
            //    把 tokenRateLimiter.reserve() 下沉到 lambda 回调 invokeLlmWithRateLimitAndBackpressure 内部！
            //    这样如果本轮是崩溃恢复 Replay 命中 DB 缓存，lambda 根本不会被调用 -> 0 限流损耗、0 额外配额占用！
            llmOutcome = stepExecutor.executeLlmTurnDurable(
                    runId, epoch, stepSeq, "llm", "turn=" + turnIndex,
                    () -> invokeLlmWithRateLimitAndBackpressure(
                            request.serviceName(), runId, stepKey, turnIndex, estimatedTokens, tokenBudget,
                            new Prompt(snapshotMessages, chatOptions)
                    )
            );
        } catch (TokenBudgetExceededException ex) {
            return finishRun(runId, request.fingerprint(), epoch, status, RunStatus.FAILED,
                    stepSeq, totalPromptTokens, totalCompletionTokens, startNs,
                    null, null, null, null, "TOKEN_BUDGET_EXCEEDED");
        } catch (RetryableRateLimitException ex) {
            // ④ ★ 毒丸熔断保护（Poison-Pill Guard）：
            //    如果上游 API 账号欠费永久 429，任务不断泊车唤醒会把 epoch 越推越高。
            //    超过 12 轮果断判死 RATE_LIMIT_RETRIES_EXHAUSTED，绝不无限循环打爆延迟队列！
            if (epoch >= 12L) {
                return finishRun(runId, request.fingerprint(), epoch, status, RunStatus.FAILED,
                        stepSeq, totalPromptTokens, totalCompletionTokens, startNs,
                        null, null, null, null, "RATE_LIMIT_RETRIES_EXHAUSTED");
            }
            // ⑤ ★ 优雅泊车（不直接判死 FAILED，也不在内存里 Thread.sleep 占资源！）：
            //    MySQL 释放租约并写 next_trigger_at + Redis ZSet 注册精确延迟唤醒 + 推 SSE 告知前端！
            Instant triggerAt = Instant.now().plusMillis(ex.getRetryAfterMs());
            String reason = "RETRY_SCHEDULED:" + ex.getReasonCode();
            runRepo.parkForDelayedRetryFenced(runId, epoch, triggerAt, reason);
            delayScheduler.scheduleDelayedDispatch(runId, ex.getRetryAfterMs());
            publishSse(runId, epoch, "RATE_LIMITED_RETRY_SCHEDULED", Map.of(
                    "reason", ex.getReasonCode(), "retryAfterMs", ex.getRetryAfterMs()
            ));
            return runRepo.findById(runId).map(this::buildReportFromDb)
                    .orElseThrow(() -> new IllegalStateException("Run missing after parking: " + runId));
        }
```

#### 逻辑段 A3：终态 JSON 收口与逐个工具过 `PolicyGuard`（L320–L398）
```java
        // ① 如果模型没有请求调任何工具 -> 说明模型认为证据充分，直接解析 JSON 并收口 COMPLETED！
        if (!llmTurn.hasToolCalls()) {
            ParsedDiagnosis parsed = parseDiagnosisJson(llmTurn.text());
            checkpointRepo.saveCheckpointFenced(
                    runId, stepSeq, epoch, "COMPLETED",
                    toJson(new CheckpointState(metricsOut, logsOut, seenToolSignatures, List.of(parsed.rootCause()), null))
            );
            return finishRun(runId, request.fingerprint(), epoch, status, RunStatus.COMPLETED,
                    stepSeq, totalPromptTokens, totalCompletionTokens, startNs,
                    parsed.rootCause(), parsed.evidenceSummary(), parsed.recommendedAction(),
                    null, "COMPLETED");
        }

        // ② 严格按 OpenAI 协议，把大模型这一轮的 tool_calls 包装成 AssistantMessage 放进历史！
        List<AssistantMessage.ToolCall> springToolCalls = llmTurn.toolCalls().stream()
                .map(tc -> new AssistantMessage.ToolCall(tc.id(), "function", tc.name(), tc.arguments()))
                .toList();
        messages.add(AssistantMessage.builder()
                .content(llmTurn.text() != null ? llmTurn.text() : "")
                .toolCalls(springToolCalls)
                .build());

        List<ToolResponseMessage.ToolResponse> toolResponses = new ArrayList<>();

        for (WriteAheadStepExecutor.CachedToolCall toolCall : llmTurn.toolCalls()) {
            String toolName = toolCall.name();
            String argsJson = toolCall.arguments();
            // ③ subKey 优先用模型返回的 toolCall.id（如 call_redis_1），保证唯一寻址
            String subKey = (toolCall.id() != null && !toolCall.id().isBlank()) ? toolCall.id() : "tool:" + toolName;
            // ④ 生成 64 位 Canonical 确定性幂等键
            String idemKey = IdempotencyKeyGenerator.generate(runId, stepSeq, subKey, toolName, argsJson);

            // ⑤ ★ 独立于 LLM 的代码级安全护轨裁决！（详见 04A）
            PolicyGuard.EvaluationResult eval = policyGuard.evaluateToolCall(toolName, argsJson, seenToolSignatures);

            if (eval.decision() == PolicyGuard.DecisionType.LOOP_DETECTED) {
                return finishRun(runId, request.fingerprint(), epoch, status, RunStatus.FAILED,
                        stepSeq, totalPromptTokens, totalCompletionTokens, startNs,
                        null, null, null, null, "DEAD_LOOP_CIRCUIT_BREAKER");
            }

            if (eval.decision() == PolicyGuard.DecisionType.REQUIRE_APPROVAL) {
                // ⑥ ★ 幂等复用审批单（P2-9 加固）：防止“插入审批单后、更新 agent_run=WAITING_APPROVAL 前崩溃”重跑撞唯一索引！
                AgentApprovalEntity approvalEntity = approvalRepo.findByIdempotencyKey(idemKey)
                        .orElseGet(() -> {
                            String newId = "apr-" + UUID.randomUUID().toString().replace("-", "").substring(0, 10);
                            AgentApprovalEntity created = new AgentApprovalEntity(
                                    newId, runId, stepSeq, subKey, eval.riskLevel(),
                                    toolName, argsJson, idemKey, extractReasonOrDefault(argsJson, eval.message()),
                                    ApprovalDecision.PENDING, null, null,
                                    Instant.now().plusSeconds(approvalTimeoutSeconds), null, Instant.now()
                            );
                            approvalRepo.insert(created);
                            return created;
                        });
                checkpointRepo.saveCheckpointFenced(...);
                // ⑦ 直接 return 退出方法！根本不会走到下面第 ⑧ 步执行工具 -> 物理阻断越权变更！
                return finishRun(runId, request.fingerprint(), epoch, status, RunStatus.WAITING_APPROVAL,
                        stepSeq, totalPromptTokens, totalCompletionTokens, startNs,
                        "Pending high-risk remediation approval: " + toolName, ..., approvalEntity.toPendingApproval(), "WAITING_HUMAN_APPROVAL");
            }

            // ⑧ 仅 L0/L1 且非重复的合法工具才能走到这里：通过持久化执行器调用远端 MCP
            WriteAheadStepExecutor.StepOutcome<String> toolOutcome = stepExecutor.executeReadToolDurable(
                    runId, epoch, stepSeq, subKey, toolName, argsJson,
                    () -> invokeToolWithBackpressure(toolName, argsJson)
            );
            toolResponses.add(new ToolResponseMessage.ToolResponse(toolCall.id(), toolName, toolOutcome.value()));
        }

        // ⑨ 把本轮所有工具回执打包成 ToolResponseMessage 拼回历史，保存 Checkpoint，准备进入下一轮！
        messages.add(ToolResponseMessage.builder().responses(toolResponses).build());
        checkpointRepo.saveCheckpointFenced(...);

        if (turn == 0) {
            crashFaultInjector.maybeCrash("AFTER_TURN0_TOOL"); // 混沌测试引信（生产集合为空，零开销）
        }
    }
```

---

### 2.3 LLM 调用内部封装：`invokeLlmWithRateLimitAndBackpressure()`（L473–L515）

这 42 行代码是 **限流 + 舱壁 + 退还防泄漏 + 429 识别** 四重保护的教科书写法：

```java
private WriteAheadStepExecutor.CachedLlmTurn invokeLlmWithRateLimitAndBackpressure(
        String tenantKey, String runId, String stepKey, int attempt, int estimatedTokens, int tokenBudget, Prompt prompt
) {
    // ① 阶段一：Redis Lua 原子预扣 RPM + TPM + 单任务 Budget
    LlmTokenRateLimiter.ReserveDecision reserve = tokenRateLimiter.reserve(
            tenantKey, runId, stepKey, estimatedTokens, tokenBudget
    );
    if (!reserve.allowed()) {
        // 区分“不可重试的硬预算用尽”与“可重试的分钟级 RPM/TPM 限流”！
        if ("RUN_BUDGET_EXCEEDED".equals(reserve.reasonCode())) {
            throw new TokenBudgetExceededException("Run token budget exceeded for run=" + runId);
        }
        throw new RetryableRateLimitException(reserve.reasonCode(), reserve.retryAfterMs());
    }

    // ② 获取 Semaphore 并发许可（必须在 try 之前拿，finally 必定释放！）
    acquirePermit();
    try {
        ChatResponse chatResponse = chatModel.call(prompt);
        int promptTok = 0, completionTok = 0;
        if (chatResponse.getMetadata() != null && chatResponse.getMetadata().getUsage() != null) {
            Usage usage = chatResponse.getMetadata().getUsage();
            promptTok = usage.getPromptTokens() != null ? usage.getPromptTokens() : 0;
            completionTok = usage.getCompletionTokens() != null ? usage.getCompletionTokens() : 0;
        }
        // ③ ★ 阶段二：用真实 usage 与原 minuteBucket 精准多退少补！
        tokenRateLimiter.reconcile(tenantKey, runId, stepKey, reserve.minuteBucket(), promptTok + completionTok);

        AssistantMessage out = chatResponse.getResult().getOutput();
        List<WriteAheadStepExecutor.CachedToolCall> toolCalls = out.hasToolCalls()
                ? out.getToolCalls().stream()
                .map(tc -> new WriteAheadStepExecutor.CachedToolCall(tc.id(), tc.name(), tc.arguments()))
                .toList()
                : List.of();
        return new WriteAheadStepExecutor.CachedLlmTurn(out.getText(), toolCalls, promptTok, completionTok);
    } catch (RuntimeException ex) {
        // ④ ★ 绝不能漏的异常退还！如果调用超时或厂商返回 429，立刻按 actual=0 把预扣额度全额退回 Redis！
        tokenRateLimiter.reconcile(tenantKey, runId, stepKey, reserve.minuteBucket(), 0);
        if (isUpstreamRateLimitError(ex)) {
            long backoffMs = delayScheduler.computeExponentialBackoffWithJitterMs(attempt, 1000L, 30_000L);
            throw new RetryableRateLimitException("UPSTREAM_LLM_429", backoffMs);
        }
        throw ex;
    } finally {
        ioSemaphore.release();
    }
}
```

---

### 2.4 路径 B 审批后自愈闭环：`executeApprovedActionFlow()`（L403–L452）

```java
private DiagnosisReport executeApprovedActionFlow(AgentRunEntity run, RunStatus status, long epoch, long startNs) {
    String runId = run.runId();
    IncidentRequest request = fromJson(run.requestJson(), IncidentRequest.class);
    AgentApprovalEntity approval = approvalRepo.findLatestByRunId(runId)
            .orElseThrow(() -> new IllegalStateException("No approval record found for resuming run: " + runId));

    // ① 再次二次防御校验：绝不允许非 APPROVED 的审批单进入写执行阶段！
    if (approval.decision() != ApprovalDecision.APPROVED) {
        throw new IllegalStateException("Approval [" + approval.approvalId() + "] is not APPROVED: " + approval.decision());
    }

    // ② 状态推进：RESUMING -> EXECUTING_ACTION（同样兼容崩溃重启时已在 EXECUTING_ACTION 的情况！）
    if (status == RunStatus.RESUMING) {
        runRepo.transitionStatusFenced(
                runId, epoch, RunStatus.RESUMING, RunStatus.EXECUTING_ACTION,
                "EXECUTING_ACTION", approval.stepSeq(), run.tokensUsed(), null, null, null, false
        );
        status = RunStatus.EXECUTING_ACTION;
    }

    // ③ ★ Write-Ahead 两阶段幂等执行高危回滚（并传入下游 query_action_status 反查回调，封死 R1 崩溃窗口！）
    WriteAheadStepExecutor.StepOutcome<String> actionOutcome = stepExecutor.executeWriteActionDurable(
            runId, epoch, approval.stepSeq(), approval.subKey(),
            approval.proposedTool(), approval.proposedArgsJson(), approval.idempotencyKey(),
            enrichedArgs -> invokeToolWithBackpressure(approval.proposedTool(), enrichedArgs),
            idemKey -> invokeToolWithBackpressure("query_action_status", toJson(Map.of("idempotencyKey", idemKey)))
    );

    // ④ 状态推进：EXECUTING_ACTION -> VERIFYING（绝不“回滚完就撒手不管”，必须二次巡检验证！）
    if (status == RunStatus.EXECUTING_ACTION) {
        runRepo.transitionStatusFenced(
                runId, epoch, RunStatus.EXECUTING_ACTION, RunStatus.VERIFYING,
                "VERIFYING", approval.stepSeq() + 1, run.tokensUsed(), null, null, null, false
        );
        status = RunStatus.VERIFYING;
    }

    // ⑤ 变更后二次健康巡检（同样走 executeReadToolDurable，支持巡检阶段崩溃 Replay！）
    String verifyArgs = toJson(Map.of("serviceName", request.serviceName()));
    WriteAheadStepExecutor.StepOutcome<String> verifyOutcome = stepExecutor.executeReadToolDurable(
            runId, epoch, approval.stepSeq() + 1, "verify:query_service_metrics",
            "query_service_metrics", verifyArgs,
            () -> invokeToolWithBackpressure("query_service_metrics", verifyArgs)
    );

    // ⑥ 从 DB 汇总全生命周期历史步骤的真实 Token 总消耗，收口 COMPLETED！
    int[] tokenTotals = sumPersistedTokens(runId);
    return finishRun(
            runId, request.fingerprint(), epoch, status, RunStatus.COMPLETED,
            approval.stepSeq() + 1, tokenTotals[0], tokenTotals[1], startNs,
            "High-risk remediation [" + approval.proposedTool() + "] executed idempotently after approval by " + approval.approver(),
            "Action receipt: " + abbreviate(actionOutcome.value(), 180) + " | Post-verify metrics: " + abbreviate(verifyOutcome.value(), 180),
            "Remediation completed and verified.", null, "REMEDIATED_AND_VERIFIED"
    );
}
```

---

### 2.5 真机踩坑出的 JSON 容错：`stripMarkdownCodeFence()`（L623–L639）

```java
private String stripMarkdownCodeFence(String text) {
    String trimmed = text.trim();
    if (trimmed.startsWith("```")) {                      // ① 真实 DeepSeek 常输出 ```json\n{...}\n```
        int firstNewline = trimmed.indexOf('\n');
        if (firstNewline > 0) {
            trimmed = trimmed.substring(firstNewline + 1); // ② 剥掉第一行 ```json
        }
        int lastFence = trimmed.lastIndexOf("```");
        if (lastFence >= 0) {
            trimmed = trimmed.substring(0, lastFence);     // ③ 剥掉结尾 ```
        }
        trimmed = trimmed.trim();
    }
    // ④ 双重保险：如果模型在 JSON 前后还加了废话（如“诊断结果如下：{...} 希望能帮到你”），精准截取最外层 { ... }！
    int start = trimmed.indexOf('{');
    int end = trimmed.lastIndexOf('}');
    if (start >= 0 && end > start) {
        return trimmed.substring(start, end + 1);
    }
    return trimmed;
}
```

---

## 三、小白看源码必卡 5 问（FAQ）

1. **Q：`HybridAgentEngine` 构造函数注入了 18 个依赖，会不会太多了？为什么不拆成更多 Service？**  
   **A**：这是有意为之的“**协调者模式（Orchestrator / Facade）**”。底层每个职责其实都已经彻底拆分到独立组件里了（`LeaseManager` 管租约、`PolicyGuard` 管风控、`WriteAheadStepExecutor` 管落盘重放、`LlmTokenRateLimiter` 管限流、`RedisStreamSseBroker` 管推流、`SandboxLogOffloader` 管大日志）。`HybridAgentEngine` 自身不含任何 SQL、不含任何 Lua、不含任何 Docker 指令，只负责把它们像乐高积木一样按状态机串联起来。

2. **Q：`finishRun()` 里调用 `publishSse()` 外面包了 `try-catch` 吞掉异常（L579–L585），为什么要吞异常？**  
   **A**：因为主业务诊断报告已经成功落盘 MySQL `COMPLETED` 了！SSE 推流属于“非核心可观测通知”，绝不能因为 Redis 推送瞬间抖动一下，导致一个已经成功完成的任务给调用方抛出 HTTP 500 报错（而且前端重连或轮询 DB 照样能拿到完整报告）。

3. **Q：为什么 `executeDiagnosisFlow` 里循环结束（超出 `maxSteps`）不是直接抛异常，而是调用 `finishRun(..., RunStatus.FAILED, ..., "MAX_STEPS_EXCEEDED")`？**  
   **A**：如果直接抛未捕获异常，MySQL 里的 `agent_run.status` 会永远停留在 `INVESTIGATING`，15 秒后租约过期，`DurableReconciler` 就会把它当成“Worker 崩溃”无限次捞起来重试！只有显式推进到终态 `FAILED` 并清空租约（`clearLease = true`），状态机才算真正安全闭合。

4. **Q：审批后路径 B（`executeApprovedActionFlow`）为什么最后要调 `sumPersistedTokens(runId)` 重新从 `agent_step_log` 求和？**  
   **A**：因为路径 B 可能是 10 分钟后由**另一台 JVM 节点**唤醒执行的，路径 A 跑完时内存里的局部变量 `totalPromptTokens` 早就不存在了！所以路径 B 从持久化真相源 `agent_step_log` 把该 `runId` 所有历史轮次的 Token 精确加总，保证最终报告的计费账单一分不差。

5. **Q：`extractReasonOrDefault()`（L641–L650）里为什么要 `abbreviate(chosen, 2000)`？**  
   **A**：接入真实 DeepSeek 实测时，模型把详细证据全写进了回滚 `reason` 参数里，长度达 572 字符直接撑爆了早期 `VARCHAR(512)`！虽然我们把表字段升级成了 `TEXT`，但代码层依然保留 2000 字符的防御性截断，防极端超长输出撑爆审批表和前端卡片。

---

## 四、IDEA 逐行 Debug 作业 + 面试升华

### 动手 Debug 实操（完整走一遍路径 A → 挂起 → 路径 B）
1. 打开 `HybridAgentEngineIntegrationTest.java` 或 `DeepSeekLiveSmokeTest.java`，在 `HybridAgentEngine.java` 打下 4 个断点：L191（双路径分流）、L353（拦截高危回滚落盘审批）、L416（路径 B 开始执行回滚）、L433（进入 `VERIFYING` 二次巡检）；
2. Debug 运行 `GoldenEvalSuiteTest` 或 `DurableExecutionIntegrationTest` 的审批用例；
3. 观察：第 1 次经过 L191 时 `status == CREATED` 走进路径 A；审批通过后第 2 次经过 L191 时 `status == RESUMING` 精准切进路径 B，且 `epoch` 比路径 A 时递增了！

### ⚠️ 当前短板
- 单轮 LLM 返回多个只读 `ToolCall` 时（L337），目前是 `for` 串行逐个执行，尚未升级为同轮 `CompletableFuture` 并行扇出；
- 路径 B 的 `VERIFYING` 二次巡检目前固定拉取一次 `query_service_metrics` 作为回滚后证据附在报告中，尚未对接“若 5xx 仍未下降则自动二次升级告警”的自动判定规则。

### 📌 生产延伸
- 可将 `HybridAgentEngine` 按阶段进一步抽象成可插拔的 `GraphNode` 状态节点注册表，支持针对不同业务域（数据库排障、网关排障、发布排障）配置不同的 Workflow 节点编排图。

### 💬 一句话面试话术
> **“`HybridAgentEngine` 采用双路径无状态协调架构：路径 A 跑确定性初筛与受控 ReAct 循环，命中高危变更即落盘挂起零内存驻留；人工审批后由任意集群节点唤醒切入路径 B，完成 Write-Ahead 幂等变更与 `VERIFYING` 二次健康巡检，全程通过限流下沉、429 泊车毒丸熔断和 Markdown JSON 剥离保证了生产级鲁棒性。”**
