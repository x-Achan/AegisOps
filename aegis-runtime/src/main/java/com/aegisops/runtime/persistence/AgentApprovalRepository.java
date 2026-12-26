package com.aegisops.runtime.persistence;

import com.aegisops.common.enums.ApprovalDecision;
import com.aegisops.common.enums.ToolRiskLevel;
import org.springframework.jdbc.core.RowMapper;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;

import java.sql.Timestamp;
import java.time.Instant;
import java.util.List;
import java.util.Optional;

@Repository
public class AgentApprovalRepository {

    private static final RowMapper<AgentApprovalEntity> ROW_MAPPER = (rs, rowNum) -> new AgentApprovalEntity(
            rs.getString("approval_id"),
            rs.getString("run_id"),
            rs.getInt("step_seq"),
            rs.getString("sub_key"),
            ToolRiskLevel.valueOf(rs.getString("risk_level")),
            rs.getString("proposed_tool"),
            rs.getString("proposed_args_json"),
            rs.getString("idempotency_key"),
            rs.getString("reason"),
            ApprovalDecision.valueOf(rs.getString("decision")),
            rs.getString("approver"),
            rs.getString("comment"),
            rs.getTimestamp("expire_at").toInstant(),
            rs.getTimestamp("decided_at") != null ? rs.getTimestamp("decided_at").toInstant() : null,
            rs.getTimestamp("created_at").toInstant()
    );

    private final JdbcClient jdbc;

    public AgentApprovalRepository(JdbcClient jdbc) {
        this.jdbc = jdbc;
    }

    public void insert(AgentApprovalEntity entity) {
        jdbc.sql("""
                INSERT INTO agent_approval (
                    approval_id, run_id, step_seq, sub_key, risk_level,
                    proposed_tool, proposed_args_json, idempotency_key, reason,
                    decision, approver, comment, expire_at, decided_at, created_at
                ) VALUES (
                    :approvalId, :runId, :stepSeq, :subKey, :riskLevel,
                    :proposedTool, :proposedArgsJson, :idempotencyKey, :reason,
                    :decision, :approver, :comment, :expireAt, :decidedAt, :createdAt
                )
                """)
                .param("approvalId", entity.approvalId())
                .param("runId", entity.runId())
                .param("stepSeq", entity.stepSeq())
                .param("subKey", entity.subKey())
                .param("riskLevel", entity.riskLevel().name())
                .param("proposedTool", entity.proposedTool())
                .param("proposedArgsJson", entity.proposedArgsJson())
                .param("idempotencyKey", entity.idempotencyKey())
                .param("reason", entity.reason())
                .param("decision", entity.decision().name())
                .param("approver", entity.approver())
                .param("comment", entity.comment())
                .param("expireAt", Timestamp.from(entity.expireAt()))
                .param("decidedAt", entity.decidedAt() != null ? Timestamp.from(entity.decidedAt()) : null)
                .param("createdAt", Timestamp.from(entity.createdAt()))
                .update();
    }

    public Optional<AgentApprovalEntity> findById(String approvalId) {
        return jdbc.sql("SELECT * FROM agent_approval WHERE approval_id = :approvalId")
                .param("approvalId", approvalId)
                .query(ROW_MAPPER)
                .optional();
    }

    public Optional<AgentApprovalEntity> findByIdempotencyKey(String idempotencyKey) {
        return jdbc.sql("SELECT * FROM agent_approval WHERE idempotency_key = :idemKey")
                .param("idemKey", idempotencyKey)
                .query(ROW_MAPPER)
                .optional();
    }

    public Optional<AgentApprovalEntity> findLatestByRunId(String runId) {
        return jdbc.sql("""
                SELECT * FROM agent_approval
                 WHERE run_id = :runId
                 ORDER BY created_at DESC
                 LIMIT 1
                """)
                .param("runId", runId)
                .query(ROW_MAPPER)
                .optional();
    }

    public boolean decideAtomic(String approvalId, ApprovalDecision decision, String approver, String comment) {
        Instant now = Instant.now();
        int updated = jdbc.sql("""
                UPDATE agent_approval
                   SET decision = :decision,
                       approver = :approver,
                       comment = :comment,
                       decided_at = :decidedAt
                 WHERE approval_id = :approvalId
                   AND decision = 'PENDING'
                """)
                .param("decision", decision.name())
                .param("approver", approver)
                .param("comment", comment)
                .param("decidedAt", Timestamp.from(now))
                .param("approvalId", approvalId)
                .update();
        return updated == 1;
    }

    public List<AgentApprovalEntity> findExpiredPending(Instant now, int limit) {
        return jdbc.sql("""
                SELECT * FROM agent_approval
                 WHERE decision = 'PENDING'
                   AND expire_at <= :now
                 ORDER BY expire_at ASC
                 LIMIT :limit
                """)
                .param("now", Timestamp.from(now))
                .param("limit", limit)
                .query(ROW_MAPPER)
                .list();
    }

    public void forceExpireApproval(String approvalId, Instant expiredAt) {
        jdbc.sql("UPDATE agent_approval SET expire_at = :expiredAt WHERE approval_id = :approvalId")
                .param("expiredAt", Timestamp.from(expiredAt))
                .param("approvalId", approvalId)
                .update();
    }
}
