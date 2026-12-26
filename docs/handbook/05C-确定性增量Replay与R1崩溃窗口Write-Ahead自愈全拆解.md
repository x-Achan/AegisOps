# 05C - 确定性增量 Replay 与 R1 崩溃窗口 Write-Ahead 自愈源码全拆解

> **所属卷**：第三卷 · MySQL 持久化内核、Redis 高阶治理与异步安全底座  
> **阅读难度**：★★★★☆（全项目最具差异化的分布式一致性核心源码，逐行不省略）  
> **前置阅读**：[05B-分布式租约-心跳续期与FencingToken防脑裂源码全解析.md](./05B-分布式租约-心跳续期与FencingToken防脑裂源码全解析.md)

---

## 本课源码定位导航表

| 涉及文件（相对仓库根目录） | 核心类 | 关键方法 | 起止行号 |
| :--- | :--- | :--- | :---: |
| `aegis-runtime/src/main/java/com/aegisops/runtime/durable/WriteAheadStepExecutor.java` | 持久化步骤执行器 | `executeReadToolDurable()`（只读工具 Replay） | L66–L101 |
| `aegis-runtime/src/main/java/com/aegisops/runtime/durable/WriteAheadStepExecutor.java` | 持久化步骤执行器 | `executeLlmTurnDurable()`（LLM 轮次零扣费 Replay） | L106–L135 |
| `aegis-runtime/src/main/java/com/aegisops/runtime/durable/WriteAheadStepExecutor.java` | 持久化步骤执行器 | `executeWriteActionDurable()`（两阶段 Write-Ahead + R1 反查） | L140–L190 |
| `aegis-runtime/src/main/java/com/aegisops/runtime/durable/CrashFaultInjector.java` | 混沌崩溃引信 | `armOnce()` / `maybeCrash()` | L1–L48 |

---

## 一、零基础通识课：搞懂两件分布式绝活（确定性 Replay + Write-Ahead R1 反查）

### 1.1 绝活一：什么叫“确定性增量 Replay（零重复扣费）”？

想象你在拼一幅 5 步拼图（第 1 步拉指标、第 2 步拉日志、第 3 步问大模型 Turn 0、第 4 步查 Redis、第 5 步问大模型 Turn 1）：
- 你拼完前 4 步刚准备做第 5 步时，服务器突然断电重启！
- **普通程序**：重启后重头来过，第 3 步又要花钱再调一遍 DeepSeek！
- **AegisOps 的确定性增量 Replay**：
  - 因为每一步都用一个**确定不变的坐标 `(run_id, step_seq, sub_key)`** 存进了 MySQL `agent_step_log`；
  - 重启后代码重新从第 1 行跑起，走到第 1、2、3、4 步时，先查表发现 `exec_status == SUCCEEDED` → **直接把表里存好的 `result_ref` 拿出来用，压根不发任何网络请求！**
  - 直到走到第 5 步，查表发现还没记录，才真正发起第 5 步的网络调用！

### 1.2 绝活二：什么叫“R1 崩溃窗口”？为什么只靠 Replay 救不了高危写操作？

只读工具（查指标/查 Redis）哪怕查两遍也无害；**但高危写操作（把线上版本回滚到 `v2.4.1`）绝不能稀里糊涂执行两遍！**

看这个分布式系统里最恐怖的 **“幽灵 5 毫秒（R1 崩溃窗口）”**：
1. `t = 0ms`：Worker 1 发起 HTTP 请求调用下游 MCP `rollback_service_release(v2.4.1)`；
2. `t = 40ms`：**下游已经成功把知光社区回滚到了 `v2.4.1`**，把成功回执发回网络；
3. `t = 42ms`：回执刚到达 Worker 1，Worker 1 还没来得及执行 `UPDATE agent_step_log SET exec_status='SUCCEEDED'`，**机房断电 / K8s OOM `kill -9` 了！**
4. `t = 57s`：新节点 Worker 2 接管恢复。此时翻 MySQL 看到：本地没有 `SUCCEEDED` 记录！
   - **❌ 如果 Worker 2 傻傻以为“还没执行过”，直接再调一次回滚**：万一下游系统不支持幂等，或者人工已经介入发了新版本 `v2.4.3`，这一脚重放直接酿成二次生产事故！
   - **✅ AegisOps 的 Write-Ahead Intent（预写意图）解法**：
     1. **发请求前**：先在本地 MySQL 落盘一条 **`exec_status = 'DISPATCHING'`** + 确定性 64 位 `idempotency_key`；
     2. **恢复时**：Worker 2 一查表，发现躺着一条 **`DISPATCHING`**——立刻警觉：“上次大概率死在 R1 崩溃窗口里了！”于是**先调下游只读反查接口 `query_action_status(idempotencyKey)`**：
        - 下游回答 `{"found": true, "receipt": ...}` → **实锤已经回滚过了！** Worker 2 只补齐本地 `SUCCEEDED` 状态，**0 次二次回滚！**
        - 下游回答 `{"found": false}` → **实锤上次请求没打到下游！** Worker 2 这才带着同一个 `idempotencyKey` 安全执行一次！

---

## 二、完整源码逐行精读：`WriteAheadStepExecutor.java`（全量 3 大核心方法）

### 2.1 只读工具持久化执行：`executeReadToolDurable()`（L66–L101）

```java
public StepOutcome<String> executeReadToolDurable(
        String runId, long epoch, int stepSeq, String subKey,
        String toolName, String argsJson, Supplier<String> toolInvocation
) {
    // ① ★ 增量 Replay 命中检查：用 (runId, stepSeq, subKey) 三元组精确查库！
    Optional<AgentStepLogEntity> existing = stepLogRepo.findStep(runId, stepSeq, subKey);
    if (existing.isPresent() && existing.get().execStatus() == StepExecStatus.SUCCEEDED) {
        log.info("[Replay] Skipping already SUCCEEDED read tool run={} step={}:{} tool={}",
                runId, stepSeq, subKey, toolName);
        // 直接复用持久化的 resultRef，标记 replayed = true，零外部网络请求！
        return new StepOutcome<>(existing.get().resultRef(), true, 0, 0);
    }

    // ② 计算 64 位 Canonical 确定性幂等键，并在调用外部工具【之前】先落盘 DISPATCHING（带 epoch 围栏校验！）
    //    思考：为什么要先落 DISPATCHING 再调工具？
    //    如果本 Worker 已经因为 GC 失去了租约，upsertDispatchingFenced 会立刻抛 StaleEpochException，
    //    连无用的外部 MCP 请求都省下来了！
    String idemKey = IdempotencyKeyGenerator.generate(runId, stepSeq, subKey, toolName, argsJson);
    stepLogRepo.upsertDispatchingFenced(runId, stepSeq, subKey, epoch, StepType.TOOL_READ, toolName, idemKey, argsJson);

    long startNs = System.nanoTime();
    try {
        // ③ ★ 事务外执行真正的网络 MCP 调用！绝不占用数据库连接！
        String output = toolInvocation.get();
        long latencyMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startNs);
        // ④ 成功拿到结果后，再走 1ms 短事务落盘 SUCCEEDED（再次校验 epoch 围栏！）
        stepLogRepo.markSucceededFenced(runId, stepSeq, subKey, epoch, output, 0, 0, latencyMs);
        return new StepOutcome<>(output, false, 0, 0);
    } catch (StaleEpochException | CrashFaultInjector.SimulatedWorkerCrashException ex) {
        // ⑤ ★ 致命控制异常（脑裂 / 混沌强杀）绝不能降级吞掉，原样向上抛出中断执行！
        throw ex;
    } catch (Exception ex) {
        // ⑥ 普通网络超时/工具异常 -> 持久化记录 FAILED 与降级 JSON，不把整个诊断任务直接炸死！
        long latencyMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startNs);
        String degraded = "{\"degraded\":true,\"tool\":\"" + toolName + "\",\"error\":\"" + sanitize(ex.getMessage()) + "\"}";
        stepLogRepo.markFailedFenced(runId, stepSeq, subKey, epoch, degraded, ex.getMessage(), latencyMs);
        return new StepOutcome<>(degraded, false, 0, 0);
    }
}
```

---

### 2.2 LLM 推理轮次持久化执行：`executeLlmTurnDurable()`（L106–L135）

```java
public StepOutcome<CachedLlmTurn> executeLlmTurnDurable(
        String runId, long epoch, int stepSeq, String subKey,
        String requestDigest, Supplier<CachedLlmTurn> llmInvocation
) {
    // ① ★ 崩溃恢复零重复扣费核心！
    Optional<AgentStepLogEntity> existing = stepLogRepo.findStep(runId, stepSeq, subKey);
    if (existing.isPresent() && existing.get().execStatus() == StepExecStatus.SUCCEEDED) {
        AgentStepLogEntity row = existing.get();
        log.info("[Replay] Skipping already SUCCEEDED LLM turn run={} step={}:{} (0 extra tokens burned)",
                runId, stepSeq, subKey);
        // 把上次落盘的 CachedLlmTurn（含 text + toolCalls 列表 + token 统计）反序列化出来！
        // 注意：此时 llmInvocation.get() 根本不会被执行！
        //       也就意味着连里面的 tokenRateLimiter.reserve() 都不会触发 -> 零额度损耗 + 零 LLM 扣费！
        CachedLlmTurn cached = deserializeLlmTurn(row.resultRef());
        return new StepOutcome<>(cached, true, row.promptTokens(), row.completionTokens());
    }

    // ② 未命中缓存：落盘 DISPATCHING -> 事务外执行 llmInvocation（限流预扣 + Semaphore + chatModel.call + 校准）
    String idemKey = IdempotencyKeyGenerator.generate(runId, stepSeq, subKey, "chat_model", requestDigest);
    stepLogRepo.upsertDispatchingFenced(runId, stepSeq, subKey, epoch, StepType.LLM_CALL, null, idemKey, requestDigest);

    long startNs = System.nanoTime();
    CachedLlmTurn fresh = llmInvocation.get(); // 若遇 429 泊车抛 RetryableRateLimitException，直接中断保持 DISPATCHING，下次唤醒无缝重跑本轮！
    long latencyMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startNs);

    // ③ 将本轮完整 LLM 响应序列化后落盘 SUCCEEDED，并持久化真实 prompt/completion tokens 供后续对账！
    String serialized = serializeLlmTurn(fresh);
    stepLogRepo.markSucceededFenced(
            runId, stepSeq, subKey, epoch, serialized,
            fresh.promptTokens(), fresh.completionTokens(), latencyMs
    );
    return new StepOutcome<>(fresh, false, fresh.promptTokens(), fresh.completionTokens());
}
```

---

### 2.3 高危写动作两阶段 Write-Ahead 与 R1 自愈：`executeWriteActionDurable()`（L140–L190）

**请逐行精读这 50 行——这是全项目在分布式一致性上最能打服大厂面试官的核心代码！**

```java
public StepOutcome<String> executeWriteActionDurable(
        String runId, long epoch, int stepSeq, String subKey,
        String toolName, String rawArgsJson, String idempotencyKey,
        Function<String, String> actionInvoker,           // 真正调用高危回滚工具的回调
        Function<String, String> downstreamStatusQuerier  // 调用下游 query_action_status 反查的回调
) {
    Optional<AgentStepLogEntity> existing = stepLogRepo.findStep(runId, stepSeq, subKey);
    if (existing.isPresent()) {
        AgentStepLogEntity row = existing.get();
        // ① 情况 A：上次已经彻底提交 SUCCEEDED -> 直接 Replay 复用回执，0 次重复回滚！
        if (row.execStatus() == StepExecStatus.SUCCEEDED) {
            log.info("[Replay] Skipping already SUCCEEDED write action run={} idemKey={}", runId, idempotencyKey);
            return new StepOutcome<>(row.resultRef(), true, 0, 0);
        }
        // ② ★ 情况 B：查到 DISPATCHING -> 警报！上次很可能死在“下游已执行、本地未提交”的 R1 崩溃窗口！
        if (row.execStatus() == StepExecStatus.DISPATCHING) {
            log.warn("[CrashWindowRecovery] Found DISPATCHING write action run={} idemKey={}; querying downstream status first",
                    runId, idempotencyKey);
            // 先调只读反查工具 query_action_status(idempotencyKey) 问下游：“这笔单子你执行过了吗？”
            String statusJson = downstreamStatusQuerier.apply(idempotencyKey);
            if (isDownstreamActionFound(statusJson)) {
                // ★ 下游实锤 {"found": true}！直接把本地步骤补标为 SUCCEEDED 收口，绝不二次触发回滚！
                log.info("[CrashWindowRecovery] Downstream confirmed action already executed for idemKey={}; reconciling without re-execution!",
                        idempotencyKey);
                stepLogRepo.markSucceededFenced(runId, stepSeq, subKey, epoch, statusJson, 0, 0, 0);
                return new StepOutcome<>(statusJson, true, 0, 0);
            }
            // 若下游回答 {"found": false}，说明上次发请求前就挂了，安全继续往下执行！
        }
    }

    // ③ 自动把确定性 64 位 idempotencyKey 注入参数 JSON（如 {"serviceName":"...","idempotencyKey":"9f86d..."}）
    //    就算极端情况下下游反查接口短暂异常，透传的 idempotencyKey 也能触发下游自身幂等账本二次兜底！
    String enrichedArgs = injectIdempotencyKey(rawArgsJson, idempotencyKey);

    // ④ ★ 阶段一（Write-Ahead Intent）：在任何写流量离开本机之前，必须先把意图落盘 DISPATCHING！
    stepLogRepo.upsertDispatchingFenced(
            runId, stepSeq, subKey, epoch, StepType.TOOL_WRITE, toolName, idempotencyKey, enrichedArgs
    );

    // ⑤ 真正向远端 MCP 发起高危写请求
    long startNs = System.nanoTime();
    String receiptJson = actionInvoker.apply(enrichedArgs);
    long latencyMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startNs);

    // ⑥ 混沌演练精确引信：测试中武装此点，精准在“下游回滚已成功、本地未标 SUCCEEDED”的瞬间抛强杀异常！
    crashFaultInjector.maybeCrash("WRITE_AHEAD_AFTER_MCP_BEFORE_COMMIT");

    // ⑦ ★ 阶段二：受 Fencing Token 保护正式落盘 SUCCEEDED！
    stepLogRepo.markSucceededFenced(runId, stepSeq, subKey, epoch, receiptJson, 0, 0, latencyMs);
    return new StepOutcome<>(receiptJson, false, 0, 0);
}
```

---

## 三、双沙盘推演：亲眼追踪两次 `kill -9` 怎么实现 0 重复扣费 & 0 双回滚

### 沙盘 1：Turn 0 结束后进程 `kill -9`（验证 0 重复 LLM 扣费）

| 阶段 | 动作 | `agent_step_log` 状态 | 真实调用 Mock LLM 累计次数 |
| :---: | :--- | :--- | :---: |
| **第 1 次执行** | Triage 两路完成 → Turn 0 LLM 完成 → `query_redis_diagnostics` 完成 → 💥 `AFTER_TURN0_TOOL` 强杀！ | `step=1` (2 行 `SUCCEEDED`)<br/>`step=2, sub=llm` (`SUCCEEDED`)<br/>`step=2, sub=call_redis_1` (`SUCCEEDED`) | **1 次** |
| **故障恢复** | 租约过期 → `DurableReconciler` 唤醒新 Worker（`epoch` 递增）重跑 `executeDiagnosisFlow` | 依次命中 `step=1` (Replay!) → `step=2:llm` (Replay!) → `step=2:call_redis_1` (Replay!) → **首次发起 `step=3:llm`！** | **1 + 1 = 2 次（0 重复！）** |

### 沙盘 2：R1 回滚崩溃窗口强杀（验证 0 次双回滚）

| 阶段 | 动作 | `agent_step_log` (`rollback`) | 靶场 `rollbackExecutionCount` |
| :---: | :--- | :--- | :---: |
| **第 1 次执行** | 审批通过唤醒 → 落盘 `DISPATCHING` → 调 MCP 回滚成功 → 💥 `WRITE_AHEAD_AFTER_MCP_BEFORE_COMMIT` 强杀！ | `exec_status = DISPATCHING` | **1 次**（版本已切 `v2.4.1`） |
| **故障恢复** | 租约过期 → 新 Worker 进 `executeWriteActionDurable` → 见 `DISPATCHING` → 先调 `query_action_status(idemKey)` → 返回 `found=true` → 直接标 `SUCCEEDED`！ | `exec_status = SUCCEEDED` | **依然严格 1 次（0 双回滚！）** |

---

## 四、小白看源码必卡 5 问（FAQ）

1. **Q：在 `executeLlmTurnDurable` 里，如果第 1 次调 LLM 落了 `DISPATCHING`，紧接着触发 429 泊车抛 `RetryableRateLimitException`，下次唤醒回来时会不会误入 `DISPATCHING` 当成已执行？**  
   **A**：仔细看 `executeLlmTurnDurable()`（L114）：它**只跳过 `execStatus == SUCCEEDED`**！遇到 `DISPATCHING` 会走 `upsertDispatchingFenced`（L93 的 `UPDATE ... WHERE exec_status <> 'SUCCEEDED'` 更新为新 `epoch`）然后正常重发本次 LLM 请求——因为 LLM 推理本身没有外部写副作用，只有高危写工具（`executeWriteActionDurable`）才需要 `DISPATCHING` 反查下游！

2. **Q：`upsertDispatchingFenced`（`AgentStepLogRepository.java:93`）里的 `UPDATE` 为什么要带 `AND exec_status <> 'SUCCEEDED'`？**  
   **A**：终态单向保护！绝对不允许任何意外重试把已经 `SUCCEEDED` 的步骤倒退改回 `DISPATCHING`，保证步骤状态机的单调前进性。

3. **Q：为什么 `injectIdempotencyKey` 要把 `idempotencyKey` 塞进 JSON 参数里，而不是放进 HTTP Header？**  
   **A**：因为 MCP 协议的 `tools/call` 工具参数载体就是 JSON `arguments` 对象！直接把 `idempotencyKey` 注入 JSON 参数体，不依赖任何特定 HTTP 传输层 Header，就算未来把 MCP 传输层换成 stdio 或 gRPC，下游工具照样能原封不动收到 `idempotencyKey`！

4. **Q：在 `executeLlmTurnDurable` 的 Replay 命中返回时（L120），为什么依然把 `row.promptTokens()` 和 `row.completionTokens()` 返回给外层 `HybridAgentEngine`？**  
   **A**：因为外层 `HybridAgentEngine` 每次重启时内存里的 `totalPromptTokens = 0`！Replay 跳过第 0 轮后，必须把第 0 轮之前已经花掉的 Token 数累加回 `totalPromptTokens`，这样进入第 1 轮时才能正确触发 `policyGuard.isBudgetExceeded(usedTokens, tokenBudget)` 预算熔断！

5. **Q：如果下游业务系统（比如某个老旧内部发布系统）压根没有提供 `query_action_status` 反查接口怎么办？**  
   **A**：这是真实生产里非常常见的情况！没有反查接口时有两种降级策略：① 要求下游接口支持按 `idempotencyKey` 幂等重试（重发一次也无害）；② 若下游既无反查又非幂等，发现 `DISPATCHING` 后直接转入 **`MANUAL_INTERVENTION`（人工介入确认态）**，宁可让人类 SRE 看一眼确认，绝不自动盲目重放高危变更！

---

## 五、IDEA 逐行 Debug 作业 + 面试升华

### 动手 Debug 实操
1. 打开 `BenchmarkAndChaosSuiteTest.java`，在 `WriteAheadStepExecutor.java:181`（崩溃引信）和 `WriteAheadStepExecutor.java:157`（`DISPATCHING` 反查分支）打 2 个断点；
2. Debug 运行 `exp4_chaosKillRecovery10RunsZeroDuplicateLlmAndZeroDoubleRollback`（L284）；
3. 亲眼看着第 1 遍停在 L181 抛 `SimulatedWorkerCrashException` 强杀，紧接着 Reconciler 拉起后停在 L157 调 `downstreamStatusQuerier` 拿到 `{"found":true}` 并零二次回滚优雅收口！

### ⚠️ 当前短板
- `executeWriteActionDurable` 假设下游高危工具提供了幂等键支持或 `query_action_status` 反查接口；若接入完全无状态、不可反查且非幂等的第三方老旧写接口，需额外增加 `MANUAL_INTERVENTION` 挂起态。

### 📌 生产延伸
- 可将 `agent_step_log` 的 `result_ref` 大载荷（如 > 64KB 工具响应）外置存到 MinIO/OSS，表内仅存对象 Key 引用指针，进一步瘦身 MySQL 存储与主从 Binlog 同步流量。

### 💬 一句话面试话术
> **“我们基于 `(run_id, step_seq, sub_key)` 实现了确定性增量 Replay，崩溃重启自动跳过所有 `SUCCEEDED` 的并行分支与 LLM 轮次做到零重复扣费；针对‘下游回滚已生效但本地未提交就 `kill -9`’的 R1 崩溃窗口，采用两阶段 Write-Ahead Intent——调用前先落 `DISPATCHING` 并注入确定性幂等键，恢复时发现 `DISPATCHING` 必须先调下游反查接口确认状态，10 轮强杀压测恢复率 100%、重复 LLM=0、双回滚=0。”**
