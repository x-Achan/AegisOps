package com.aegisops.runtime.durable;

import com.aegisops.common.enums.ApprovalDecision;
import com.aegisops.common.enums.RunStatus;
import com.aegisops.runtime.async.AgentTraceEvent;
import com.aegisops.runtime.async.IncidentDispatchProducer;
import com.aegisops.runtime.async.TraceEventPipeline;
import com.aegisops.runtime.engine.HybridAgentEngine;
import com.aegisops.runtime.governance.LlmTokenRateLimiter;
import com.aegisops.runtime.persistence.*;
import com.aegisops.runtime.sse.SseEventPublisher;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.transaction.support.TransactionTemplate;

import java.time.Instant;
import java.util.List;
import java.util.concurrent.ExecutorService;

/**
 * 持久化执行后台对账与恢复器（Durable Reconciler · P1/P2 加固版）：
 * 1. 扫描租约过期的活跃任务（Worker 宕机/kill -9）并同步对账 Redis Budget（闭合 Review R3）；
 * 2. 扫描到期可重试的限流任务（MySQL next_trigger_at 真相源兜底，即使 Redis ZSet 重启也不丢重试）；
 * 3. 扫描滞留的 RESUMING 任务（审批事务提交后唤醒丢失的 Outbox 兜底）；
 * 4. 扫描超时未审批的 PENDING 审批单，置 EXPIRED + CANCELLED 并补发 RUN_CANCELLED SSE 与 Trace；
 * 5. 定时调度 scheduledSweep() 采用非阻塞异步派发（优先投 Kafka，否则交虚拟线程），绝不阻塞单线程定时巡检！
 */
@Component
public class DurableReconciler {

    private static final Logger log = LoggerFactory.getLogger(DurableReconciler.class);

    public record SweepStats(
            int recoveredExpiredLeases,
            int recoveredDueDelayedRuns,
            int resumedStrandedRuns,
            int expiredApprovals
    ) {
    }

    private final AgentRunRepository runRepo;
    private final AgentStepLogRepository stepLogRepo;
    private final AgentApprovalRepository approvalRepo;
    private final TransactionTemplate transactionTemplate;
    private final HybridAgentEngine engine;
    private final LlmTokenRateLimiter tokenRateLimiter;
    private final SseEventPublisher ssePublisher;
    private final TraceEventPipeline tracePipeline;
    private final IncidentDispatchProducer dispatchProducer;
    private final ExecutorService ioVirtualExecutor;
    private final boolean enabled;

    public DurableReconciler(
            AgentRunRepository runRepo,
            AgentStepLogRepository stepLogRepo,
            AgentApprovalRepository approvalRepo,
            TransactionTemplate transactionTemplate,
            HybridAgentEngine engine,
            LlmTokenRateLimiter tokenRateLimiter,
            SseEventPublisher ssePublisher,
            TraceEventPipeline tracePipeline,
            IncidentDispatchProducer dispatchProducer,
            @Qualifier("ioVirtualExecutor") ExecutorService ioVirtualExecutor,
            @Value("${aegis.runtime.reconciler-enabled:true}") boolean enabled
    ) {
        this.runRepo = runRepo;
        this.stepLogRepo = stepLogRepo;
        this.approvalRepo = approvalRepo;
        this.transactionTemplate = transactionTemplate;
        this.engine = engine;
        this.tokenRateLimiter = tokenRateLimiter;
        this.ssePublisher = ssePublisher;
        this.tracePipeline = tracePipeline;
        this.dispatchProducer = dispatchProducer;
        this.ioVirtualExecutor = ioVirtualExecutor;
        this.enabled = enabled;
    }

    @Scheduled(fixedDelayString = "${aegis.runtime.reconciler-interval-ms:5000}")
    public void scheduledSweep() {
        if (!enabled) {
            return;
        }
        sweepInternal(true);
    }

    /** 同步执行一轮对账扫描（适合确定性集成测试直接断言恢复结果）。 */
    public SweepStats sweepOnce() {
        return sweepInternal(false);
    }

    private SweepStats sweepInternal(boolean asyncDispatch) {
        int expiredCount = expireTimedOutApprovals();
        int recoveredLeases = recoverExpiredLeases(asyncDispatch);
        int recoveredDelayed = recoverDueDelayedRuns(asyncDispatch);
        int resumedCount = resumeStrandedRuns(asyncDispatch);
        return new SweepStats(recoveredLeases, recoveredDelayed, resumedCount, expiredCount);
    }

    public int recoverExpiredLeases() {
        return recoverExpiredLeases(false);
    }

    private int recoverExpiredLeases(boolean asyncDispatch) {
        List<AgentRunEntity> expired = runRepo.findExpiredActiveRuns(Instant.now(), 20);
        int recovered = 0;
        for (AgentRunEntity run : expired) {
            try {
                // Review R3 闭环：崩溃恢复前以 MySQL step_log 真实消耗校准 Redis Budget，杜绝崩溃预扣泄漏
                reconcileRunBudgetFromDb(run.runId());
                log.info("[Reconciler] Recovering expired lease for run={} status={} oldEpoch={}",
                        run.runId(), run.status(), run.epoch());
                dispatchOrResume(run, asyncDispatch);
                recovered++;
            } catch (Exception ex) {
                log.error("[Reconciler] Failed to recover run={}: {}", run.runId(), ex.getMessage());
            }
        }
        return recovered;
    }

    public int recoverDueDelayedRuns() {
        return recoverDueDelayedRuns(false);
    }

    private int recoverDueDelayedRuns(boolean asyncDispatch) {
        List<AgentRunEntity> due = runRepo.findDueDelayedRuns(Instant.now(), 20);
        int count = 0;
        for (AgentRunEntity run : due) {
            try {
                reconcileRunBudgetFromDb(run.runId());
                log.info("[Reconciler] Resuming due delayed retry run={} reason={}",
                        run.runId(), run.terminationReason());
                dispatchOrResume(run, asyncDispatch);
                count++;
            } catch (Exception ex) {
                log.error("[Reconciler] Failed to resume delayed run={}: {}", run.runId(), ex.getMessage());
            }
        }
        return count;
    }

    public int resumeStrandedRuns() {
        return resumeStrandedRuns(false);
    }

    private int resumeStrandedRuns(boolean asyncDispatch) {
        List<AgentRunEntity> resuming = runRepo.findResumingRuns(20);
        int count = 0;
        for (AgentRunEntity run : resuming) {
            try {
                log.info("[Reconciler] Resuming stranded approved run={} epoch={}", run.runId(), run.epoch());
                dispatchOrResume(run, asyncDispatch);
                count++;
            } catch (Exception ex) {
                log.error("[Reconciler] Failed to resume run={}: {}", run.runId(), ex.getMessage());
            }
        }
        return count;
    }

    public int expireTimedOutApprovals() {
        List<AgentApprovalEntity> expiredApprovals = approvalRepo.findExpiredPending(Instant.now(), 20);
        int count = 0;
        for (AgentApprovalEntity approval : expiredApprovals) {
            Boolean changed = transactionTemplate.execute(status -> {
                boolean updated = approvalRepo.decideAtomic(
                        approval.approvalId(), ApprovalDecision.EXPIRED, "SYSTEM_RECONCILER", "Approval timed out"
                );
                if (!updated) {
                    return false;
                }
                runRepo.transitionFromWaitingApproval(approval.runId(), RunStatus.CANCELLED, "APPROVAL_TIMEOUT");
                return true;
            });
            if (Boolean.TRUE.equals(changed)) {
                log.info("[Reconciler] Expired pending approval={} -> run={} CANCELLED",
                        approval.approvalId(), approval.runId());
                runRepo.findById(approval.runId()).ifPresent(run -> {
                    ssePublisher.publish(run.runId(), run.epoch(), "RUN_CANCELLED",
                            "{\"status\":\"CANCELLED\",\"terminationReason\":\"APPROVAL_TIMEOUT\"}");
                    tracePipeline.publish(new AgentTraceEvent(
                            run.runId(), run.incidentFingerprint(), "RUN_CANCELLED", RunStatus.CANCELLED.name(),
                            0, 0, 0L, "APPROVAL_TIMEOUT", Instant.now()
                    ));
                });
                count++;
            }
        }
        return count;
    }

    private void reconcileRunBudgetFromDb(String runId) {
        int authoritativeTokens = 0;
        for (AgentStepLogEntity step : stepLogRepo.findAllByRunId(runId)) {
            authoritativeTokens += step.promptTokens() + step.completionTokens();
        }
        tokenRateLimiter.syncRunBudgetFromDb(runId, authoritativeTokens);
    }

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
}
