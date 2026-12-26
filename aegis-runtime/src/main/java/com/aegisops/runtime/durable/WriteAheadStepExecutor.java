package com.aegisops.runtime.durable;

import com.aegisops.common.enums.StepExecStatus;
import com.aegisops.common.enums.StepType;
import com.aegisops.common.util.IdempotencyKeyGenerator;
import com.aegisops.runtime.persistence.AgentStepLogEntity;
import com.aegisops.runtime.persistence.AgentStepLogRepository;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

import java.util.List;
import java.util.Optional;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;
import java.util.function.Supplier;

/**
 * Write-Ahead Intent 与确定性子分支 Replay 执行器。
 * <p>
 * 解决两轮 Review 中识别的两个最核心分布式难题：
 * 1. (D7) 基于 (run_id, step_seq, sub_key) 确定性寻址：崩溃重启后跳过所有 SUCCEEDED 的步骤与并行子分支，零重复 LLM 扣费；
 * 2. (R1) 写动作崩溃窗口防重放：调用外部高危写工具前先落 DISPATCHING；若崩溃恢复时发现 DISPATCHING，
 *    先调下游 query_action_status(idempotencyKey) 反查确认，已落盘则直接收口绝不二次回滚。
 */
@Component
public class WriteAheadStepExecutor {

    private static final Logger log = LoggerFactory.getLogger(WriteAheadStepExecutor.class);

    public record CachedToolCall(String id, String name, String arguments) {
    }

    public record CachedLlmTurn(
            String text,
            List<CachedToolCall> toolCalls,
            int promptTokens,
            int completionTokens
    ) {
        public boolean hasToolCalls() {
            return toolCalls != null && !toolCalls.isEmpty();
        }
    }

    public record StepOutcome<T>(T value, boolean replayed, int promptTokens, int completionTokens) {
    }

    private final AgentStepLogRepository stepLogRepo;
    private final ObjectMapper objectMapper;
    private final CrashFaultInjector crashFaultInjector;

    public WriteAheadStepExecutor(
            AgentStepLogRepository stepLogRepo,
            ObjectMapper objectMapper,
            CrashFaultInjector crashFaultInjector
    ) {
        this.stepLogRepo = stepLogRepo;
        this.objectMapper = objectMapper;
        this.crashFaultInjector = crashFaultInjector;
    }

    /**
     * 持久化执行只读工具步骤（支持并行分支级增量 Replay）。
     */
    public StepOutcome<String> executeReadToolDurable(
            String runId,
            long epoch,
            int stepSeq,
            String subKey,
            String toolName,
            String argsJson,
            Supplier<String> toolInvocation
    ) {
        Optional<AgentStepLogEntity> existing = stepLogRepo.findStep(runId, stepSeq, subKey);
        if (existing.isPresent() && existing.get().execStatus() == StepExecStatus.SUCCEEDED) {
            log.info("[Replay] Skipping already SUCCEEDED read tool run={} step={}:{} tool={}",
                    runId, stepSeq, subKey, toolName);
            return new StepOutcome<>(existing.get().resultRef(), true, 0, 0);
        }

        String idemKey = IdempotencyKeyGenerator.generate(runId, stepSeq, subKey, toolName, argsJson);
        stepLogRepo.upsertDispatchingFenced(runId, stepSeq, subKey, epoch, StepType.TOOL_READ, toolName, idemKey, argsJson);

        long startNs = System.nanoTime();
        try {
            String output = toolInvocation.get();
            long latencyMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startNs);
            stepLogRepo.markSucceededFenced(runId, stepSeq, subKey, epoch, output, 0, 0, latencyMs);
            return new StepOutcome<>(output, false, 0, 0);
        } catch (StaleEpochException | CrashFaultInjector.SimulatedWorkerCrashException ex) {
            throw ex;
        } catch (Exception ex) {
            long latencyMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startNs);
            String degraded = "{\"degraded\":true,\"tool\":\"" + toolName + "\",\"error\":\"" + sanitize(ex.getMessage()) + "\"}";
            stepLogRepo.markFailedFenced(runId, stepSeq, subKey, epoch, degraded, ex.getMessage(), latencyMs);
            return new StepOutcome<>(degraded, false, 0, 0);
        }
    }

    /**
     * 持久化执行 LLM 推理轮次（崩溃恢复后直接复用已落盘的 LLM 输出，零重复 Token 扣费）。
     */
    public StepOutcome<CachedLlmTurn> executeLlmTurnDurable(
            String runId,
            long epoch,
            int stepSeq,
            String subKey,
            String requestDigest,
            Supplier<CachedLlmTurn> llmInvocation
    ) {
        Optional<AgentStepLogEntity> existing = stepLogRepo.findStep(runId, stepSeq, subKey);
        if (existing.isPresent() && existing.get().execStatus() == StepExecStatus.SUCCEEDED) {
            AgentStepLogEntity row = existing.get();
            log.info("[Replay] Skipping already SUCCEEDED LLM turn run={} step={}:{} (0 extra tokens burned)",
                    runId, stepSeq, subKey);
            CachedLlmTurn cached = deserializeLlmTurn(row.resultRef());
            return new StepOutcome<>(cached, true, row.promptTokens(), row.completionTokens());
        }

        String idemKey = IdempotencyKeyGenerator.generate(runId, stepSeq, subKey, "chat_model", requestDigest);
        stepLogRepo.upsertDispatchingFenced(runId, stepSeq, subKey, epoch, StepType.LLM_CALL, null, idemKey, requestDigest);

        long startNs = System.nanoTime();
        CachedLlmTurn fresh = llmInvocation.get();
        long latencyMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startNs);

        String serialized = serializeLlmTurn(fresh);
        stepLogRepo.markSucceededFenced(
                runId, stepSeq, subKey, epoch, serialized,
                fresh.promptTokens(), fresh.completionTokens(), latencyMs
        );
        return new StepOutcome<>(fresh, false, fresh.promptTokens(), fresh.completionTokens());
    }

    /**
     * 两阶段 Write-Ahead Intent 持久化执行高危写操作（彻底封堵 R1 崩溃窗口双写漏洞）。
     */
    public StepOutcome<String> executeWriteActionDurable(
            String runId,
            long epoch,
            int stepSeq,
            String subKey,
            String toolName,
            String rawArgsJson,
            String idempotencyKey,
            Function<String, String> actionInvoker,
            Function<String, String> downstreamStatusQuerier
    ) {
        Optional<AgentStepLogEntity> existing = stepLogRepo.findStep(runId, stepSeq, subKey);
        if (existing.isPresent()) {
            AgentStepLogEntity row = existing.get();
            if (row.execStatus() == StepExecStatus.SUCCEEDED) {
                log.info("[Replay] Skipping already SUCCEEDED write action run={} idemKey={}", runId, idempotencyKey);
                return new StepOutcome<>(row.resultRef(), true, 0, 0);
            }
            if (row.execStatus() == StepExecStatus.DISPATCHING) {
                // R1 崩溃窗口自愈：上次调用下游后可能未及落盘 SUCCEEDED 即崩溃，先反查下游状态！
                log.warn("[CrashWindowRecovery] Found DISPATCHING write action run={} idemKey={}; querying downstream status first",
                        runId, idempotencyKey);
                String statusJson = downstreamStatusQuerier.apply(idempotencyKey);
                if (isDownstreamActionFound(statusJson)) {
                    log.info("[CrashWindowRecovery] Downstream confirmed action already executed for idemKey={}; reconciling without re-execution!",
                            idempotencyKey);
                    stepLogRepo.markSucceededFenced(runId, stepSeq, subKey, epoch, statusJson, 0, 0, 0);
                    return new StepOutcome<>(statusJson, true, 0, 0);
                }
            }
        }

        String enrichedArgs = injectIdempotencyKey(rawArgsJson, idempotencyKey);
        // 阶段一：调用下游之前，必须先落库 Write-Ahead DISPATCHING 意图
        stepLogRepo.upsertDispatchingFenced(
                runId, stepSeq, subKey, epoch, StepType.TOOL_WRITE, toolName, idempotencyKey, enrichedArgs
        );

        long startNs = System.nanoTime();
        String receiptJson = actionInvoker.apply(enrichedArgs);
        long latencyMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startNs);

        // 混沌测试点：精确模拟“下游回滚已成功执行，但在本地 MySQL 标记 SUCCEEDED 前进程 kill -9”的 R1 崩溃窗口
        crashFaultInjector.maybeCrash("WRITE_AHEAD_AFTER_MCP_BEFORE_COMMIT");

        // 阶段二：受 Fencing Token 保护标记 SUCCEEDED
        stepLogRepo.markSucceededFenced(runId, stepSeq, subKey, epoch, receiptJson, 0, 0, latencyMs);
        return new StepOutcome<>(receiptJson, false, 0, 0);
    }

    private boolean isDownstreamActionFound(String statusJson) {
        if (statusJson == null || statusJson.isBlank()) {
            return false;
        }
        try {
            JsonNode node = objectMapper.readTree(statusJson);
            return node.path("found").asBoolean(false);
        } catch (Exception e) {
            return false;
        }
    }

    private String injectIdempotencyKey(String rawArgsJson, String idempotencyKey) {
        try {
            JsonNode node = (rawArgsJson == null || rawArgsJson.isBlank())
                    ? objectMapper.createObjectNode()
                    : objectMapper.readTree(rawArgsJson);
            if (node instanceof ObjectNode obj) {
                obj.put("idempotencyKey", idempotencyKey);
                return objectMapper.writeValueAsString(obj);
            }
            return rawArgsJson;
        } catch (Exception e) {
            return rawArgsJson;
        }
    }

    private String serializeLlmTurn(CachedLlmTurn turn) {
        try {
            return objectMapper.writeValueAsString(turn);
        } catch (JsonProcessingException e) {
            throw new IllegalStateException("Failed to serialize CachedLlmTurn", e);
        }
    }

    private CachedLlmTurn deserializeLlmTurn(String json) {
        try {
            return objectMapper.readValue(json, CachedLlmTurn.class);
        } catch (JsonProcessingException e) {
            throw new IllegalStateException("Failed to deserialize CachedLlmTurn", e);
        }
    }

    private String sanitize(String text) {
        return text == null ? "unknown" : text.replace("\"", "'");
    }
}
