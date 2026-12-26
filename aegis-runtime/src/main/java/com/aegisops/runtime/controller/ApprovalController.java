package com.aegisops.runtime.controller;

import com.aegisops.common.model.ApprovalDecisionRequest;
import com.aegisops.common.model.DiagnosisReport;
import com.aegisops.runtime.durable.HumanApprovalService;
import com.aegisops.runtime.persistence.AgentApprovalEntity;
import jakarta.validation.Valid;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

@RestController
@RequestMapping("/api/v1/approvals")
public class ApprovalController {

    private final HumanApprovalService approvalService;

    public ApprovalController(HumanApprovalService approvalService) {
        this.approvalService = approvalService;
    }

    @GetMapping("/{approvalId}")
    public ResponseEntity<AgentApprovalEntity> getApproval(@PathVariable String approvalId) {
        return approvalService.findApproval(approvalId)
                .map(ResponseEntity::ok)
                .orElseGet(() -> ResponseEntity.notFound().build());
    }

    @PostMapping("/{approvalId}/approve")
    public DiagnosisReport approve(
            @PathVariable String approvalId,
            @Valid @RequestBody ApprovalDecisionRequest request
    ) {
        return approvalService.approveAndResume(approvalId, request.approver(), request.comment());
    }

    @PostMapping("/{approvalId}/reject")
    public DiagnosisReport reject(
            @PathVariable String approvalId,
            @Valid @RequestBody ApprovalDecisionRequest request
    ) {
        return approvalService.reject(approvalId, request.approver(), request.comment());
    }
}
