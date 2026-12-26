package com.aegisops.runtime.durable;

import com.aegisops.common.enums.ApprovalDecision;
import com.aegisops.common.enums.RunStatus;
import com.aegisops.runtime.engine.HybridAgentEngine;
import com.aegisops.runtime.persistence.AgentApprovalEntity;
import com.aegisops.runtime.persistence.AgentApprovalRepository;
import com.aegisops.runtime.persistence.AgentRunEntity;
import com.aegisops.runtime.persistence.AgentRunRepository;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.transaction.support.TransactionTemplate;

import java.time.Instant;
import java.util.List;

/**
 * 持久化执行后台对账与恢复器（Durable Reconciler）。
 * <p>
 * 负责三类生产级兜底自愈：
 * 1. 扫描租约过期的活跃任务（Worker 宕机/kill -9），重新抢占（epoch++）并从 Checkpoint 断点续传；
 * 2. 扫描滞留的 RESUMING 任务（审批事务提交后唤醒丢失的 Outbox 兜底）；
 * 3. 扫描超时未审批的 PENDING 审批单，标记 EXPIRED 并安全中止对应 Run。
 */
@Component
public class DurableReconciler {

    private static final Logger log = LoggerFactory.getLogger(DurableReconciler.class);

    public record SweepStats(int recoveredExpiredLeases, int resumedStrandedRuns, int expiredApprovals) {
    }

    private final AgentRunRepository runRepo;
    private final AgentApprovalRepository approvalRepo;
    private final TransactionTemplate transactionTemplate;
    private final HybridAgentEngine engine;
    private final boolean enabled;

    public DurableReconciler(
            AgentRunRepository runRepo,
            AgentApprovalRepository approvalRepo,
            TransactionTemplate transactionTemplate,
            HybridAgentEngine engine,
            @Value("${aegis.runtime.reconciler-enabled:true}") boolean enabled
    ) {
        this.runRepo = runRepo;
        this.approvalRepo = approvalRepo;
        this.transactionTemplate = transactionTemplate;
        this.engine = engine;
        this.enabled = enabled;
    }

    @Scheduled(fixedDelayString = "${aegis.runtime.reconciler-interval-ms:5000}")
    public void scheduledSweep() {
        if (!enabled) {
            return;
        }
        sweepOnce();
    }

    public SweepStats sweepOnce() {
        int expiredCount = expireTimedOutApprovals();
        int recoveredCount = recoverExpiredLeases();
        int resumedCount = resumeStrandedRuns();
        return new SweepStats(recoveredCount, resumedCount, expiredCount);
    }

    public int recoverExpiredLeases() {
        List<AgentRunEntity> expired = runRepo.findExpiredActiveRuns(Instant.now(), 20);
        int recovered = 0;
        for (AgentRunEntity run : expired) {
            try {
                log.info("[Reconciler] Recovering expired lease for run={} status={} oldEpoch={}",
                        run.runId(), run.status(), run.epoch());
                engine.resume(run.runId());
                recovered++;
            } catch (Exception ex) {
                log.error("[Reconciler] Failed to recover run={}: {}", run.runId(), ex.getMessage());
            }
        }
        return recovered;
    }

    public int resumeStrandedRuns() {
        List<AgentRunEntity> resuming = runRepo.findResumingRuns(20);
        int count = 0;
        for (AgentRunEntity run : resuming) {
            try {
                log.info("[Reconciler] Resuming stranded approved run={} epoch={}", run.runId(), run.epoch());
                engine.resume(run.runId());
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
                count++;
            }
        }
        return count;
    }
}
