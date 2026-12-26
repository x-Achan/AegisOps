package com.aegisops.runtime.durable;

import com.aegisops.common.enums.ApprovalDecision;
import com.aegisops.common.enums.RunStatus;
import com.aegisops.common.model.DiagnosisReport;
import com.aegisops.runtime.async.AgentTraceEvent;
import com.aegisops.runtime.async.TraceEventPipeline;
import com.aegisops.runtime.engine.HybridAgentEngine;
import com.aegisops.runtime.persistence.AgentApprovalEntity;
import com.aegisops.runtime.persistence.AgentApprovalRepository;
import com.aegisops.runtime.persistence.AgentRunEntity;
import com.aegisops.runtime.persistence.AgentRunRepository;
import com.aegisops.runtime.sse.SseEventPublisher;
import org.springframework.stereotype.Service;
import org.springframework.transaction.support.TransactionTemplate;

import java.time.Instant;
import java.util.Optional;

/**
 * Human-in-the-Loop 人工审批服务（遵循 Review D3 与 P1-6 终态事件完备性）：
 * 1. 同一 MySQL 事务内原子更新 agent_approval 与 agent_run 状态；
 * 2. 审批驳回后同步发布 RUN_CANCELLED SSE 与 Trace 事件，确保前端连接优雅关闭与审计账单完整。
 */
@Service
public class HumanApprovalService {

    private final AgentApprovalRepository approvalRepo;
    private final AgentRunRepository runRepo;
    private final TransactionTemplate transactionTemplate;
    private final HybridAgentEngine engine;
    private final SseEventPublisher ssePublisher;
    private final TraceEventPipeline tracePipeline;

    public HumanApprovalService(
            AgentApprovalRepository approvalRepo,
            AgentRunRepository runRepo,
            TransactionTemplate transactionTemplate,
            HybridAgentEngine engine,
            SseEventPublisher ssePublisher,
            TraceEventPipeline tracePipeline
    ) {
        this.approvalRepo = approvalRepo;
        this.runRepo = runRepo;
        this.transactionTemplate = transactionTemplate;
        this.engine = engine;
        this.ssePublisher = ssePublisher;
        this.tracePipeline = tracePipeline;
    }

    public Optional<AgentApprovalEntity> findApproval(String approvalId) {
        return approvalRepo.findById(approvalId);
    }

    public DiagnosisReport approveAndResume(String approvalId, String approver, String comment) {
        String runId = markApprovedInTx(approvalId, approver, comment);
        return engine.resume(runId);
    }

    public String markApprovedInTx(String approvalId, String approver, String comment) {
        return transactionTemplate.execute(status -> {
            AgentApprovalEntity approval = approvalRepo.findById(approvalId)
                    .orElseThrow(() -> new IllegalArgumentException("Approval not found: " + approvalId));

            boolean decided = approvalRepo.decideAtomic(approvalId, ApprovalDecision.APPROVED, approver, comment);
            if (!decided) {
                throw new IllegalStateException("Approval [" + approvalId + "] is no longer PENDING (current=" + approval.decision() + ")");
            }

            boolean transitioned = runRepo.transitionFromWaitingApproval(
                    approval.runId(), RunStatus.RESUMING, "APPROVED_BY_" + approver
            );
            if (!transitioned) {
                throw new IllegalStateException("Run [" + approval.runId() + "] is not in WAITING_APPROVAL state");
            }
            return approval.runId();
        });
    }

    public DiagnosisReport reject(String approvalId, String approver, String comment) {
        String runId = transactionTemplate.execute(status -> {
            AgentApprovalEntity approval = approvalRepo.findById(approvalId)
                    .orElseThrow(() -> new IllegalArgumentException("Approval not found: " + approvalId));

            boolean decided = approvalRepo.decideAtomic(approvalId, ApprovalDecision.REJECTED, approver, comment);
            if (!decided) {
                throw new IllegalStateException("Approval [" + approvalId + "] is no longer PENDING");
            }

            boolean transitioned = runRepo.transitionFromWaitingApproval(
                    approval.runId(), RunStatus.CANCELLED, "REJECTED_BY_" + approver
            );
            if (!transitioned) {
                throw new IllegalStateException("Run [" + approval.runId() + "] is not in WAITING_APPROVAL state");
            }
            return approval.runId();
        });

        AgentRunEntity run = runRepo.findById(runId)
                .orElseThrow(() -> new IllegalStateException("Run missing after reject: " + runId));
        String reason = "REJECTED_BY_" + approver;
        ssePublisher.publish(runId, run.epoch(), "RUN_CANCELLED",
                "{\"status\":\"CANCELLED\",\"terminationReason\":\"" + reason + "\"}");
        tracePipeline.publish(new AgentTraceEvent(
                runId, run.incidentFingerprint(), "RUN_CANCELLED", RunStatus.CANCELLED.name(),
                0, 0, 0L, reason, Instant.now()
        ));

        return engine.findRun(runId)
                .orElseThrow(() -> new IllegalStateException("Run missing after reject: " + runId));
    }
}
