package com.aegisops.runtime.durable;

import com.aegisops.common.enums.ApprovalDecision;
import com.aegisops.common.enums.RunStatus;
import com.aegisops.common.model.DiagnosisReport;
import com.aegisops.runtime.engine.HybridAgentEngine;
import com.aegisops.runtime.persistence.AgentApprovalEntity;
import com.aegisops.runtime.persistence.AgentApprovalRepository;
import com.aegisops.runtime.persistence.AgentRunRepository;
import org.springframework.stereotype.Service;
import org.springframework.transaction.support.TransactionTemplate;

import java.util.Optional;

/**
 * Human-in-the-Loop 人工审批服务（遵循 Review D3 事务一致性防双写丢单设计）：
 * 1. 在同一个 MySQL 本地事务内原子更新 agent_approval=APPROVED 且 agent_run=RESUMING；
 * 2. 事务提交后再唤醒 HybridAgentEngine.resume(runId) 执行高危变更与验证；
 * 3. 若事务提交后恰好崩溃未唤醒，DurableReconciler 扫描 status='RESUMING' 自动兜底续跑，绝不卡死。
 */
@Service
public class HumanApprovalService {

    private final AgentApprovalRepository approvalRepo;
    private final AgentRunRepository runRepo;
    private final TransactionTemplate transactionTemplate;
    private final HybridAgentEngine engine;

    public HumanApprovalService(
            AgentApprovalRepository approvalRepo,
            AgentRunRepository runRepo,
            TransactionTemplate transactionTemplate,
            HybridAgentEngine engine
    ) {
        this.approvalRepo = approvalRepo;
        this.runRepo = runRepo;
        this.transactionTemplate = transactionTemplate;
        this.engine = engine;
    }

    public Optional<AgentApprovalEntity> findApproval(String approvalId) {
        return approvalRepo.findById(approvalId);
    }

    /**
     * 审批通过并立即唤醒续跑（默认行为）。
     */
    public DiagnosisReport approveAndResume(String approvalId, String approver, String comment) {
        String runId = markApprovedInTx(approvalId, approver, comment);
        return engine.resume(runId);
    }

    /**
     * 仅落库 APPROVED + RESUMING，不立即同步触发执行（用于测试验证 Reconciler 扫表兜底唤醒）。
     */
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

        return engine.findRun(runId)
                .orElseThrow(() -> new IllegalStateException("Run missing after reject: " + runId));
    }
}
