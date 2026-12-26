package com.aegisops.runtime.persistence;

import com.aegisops.common.enums.RunStatus;
import com.aegisops.runtime.durable.StaleEpochException;
import org.springframework.jdbc.core.RowMapper;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;

import java.sql.Timestamp;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Optional;

/**
 * agent_run 表数据访问层：承载状态机当前态、分布式 Lease 租约与 epoch Fencing Token 原子 CAS 校验。
 */
@Repository
public class AgentRunRepository {

    private static final RowMapper<AgentRunEntity> ROW_MAPPER = (rs, rowNum) -> new AgentRunEntity(
            rs.getString("run_id"),
            rs.getString("incident_fingerprint"),
            rs.getString("service_name"),
            rs.getString("alert_title"),
            rs.getString("request_json"),
            RunStatus.valueOf(rs.getString("status")),
            rs.getString("current_node"),
            rs.getLong("epoch"),
            rs.getString("lease_owner"),
            toInstant(rs.getTimestamp("lease_expire_at")),
            toInstant(rs.getTimestamp("next_trigger_at")),
            rs.getInt("token_budget"),
            rs.getInt("tokens_used"),
            rs.getInt("max_steps"),
            rs.getInt("current_step"),
            rs.getString("workflow_version"),
            rs.getString("termination_reason"),
            rs.getString("result_json"),
            toInstant(rs.getTimestamp("created_at")),
            toInstant(rs.getTimestamp("updated_at"))
    );

    private final JdbcClient jdbc;

    public AgentRunRepository(JdbcClient jdbc) {
        this.jdbc = jdbc;
    }

    public void insert(AgentRunEntity entity) {
        jdbc.sql("""
                INSERT INTO agent_run (
                    run_id, incident_fingerprint, service_name, alert_title, request_json,
                    status, current_node, epoch, lease_owner, lease_expire_at, next_trigger_at,
                    token_budget, tokens_used, max_steps, current_step, workflow_version,
                    termination_reason, result_json, created_at, updated_at
                ) VALUES (
                    :runId, :fp, :serviceName, :alertTitle, :requestJson,
                    :status, :currentNode, :epoch, :leaseOwner, :leaseExpireAt, :nextTriggerAt,
                    :tokenBudget, :tokensUsed, :maxSteps, :currentStep, :workflowVersion,
                    :terminationReason, :resultJson, :createdAt, :updatedAt
                )
                """)
                .param("runId", entity.runId())
                .param("fp", entity.incidentFingerprint())
                .param("serviceName", entity.serviceName())
                .param("alertTitle", entity.alertTitle())
                .param("requestJson", entity.requestJson())
                .param("status", entity.status().name())
                .param("currentNode", entity.currentNode())
                .param("epoch", entity.epoch())
                .param("leaseOwner", entity.leaseOwner())
                .param("leaseExpireAt", toTimestamp(entity.leaseExpireAt()))
                .param("nextTriggerAt", toTimestamp(entity.nextTriggerAt()))
                .param("tokenBudget", entity.tokenBudget())
                .param("tokensUsed", entity.tokensUsed())
                .param("maxSteps", entity.maxSteps())
                .param("currentStep", entity.currentStep())
                .param("workflowVersion", entity.workflowVersion())
                .param("terminationReason", entity.terminationReason())
                .param("resultJson", entity.resultJson())
                .param("createdAt", toTimestamp(entity.createdAt()))
                .param("updatedAt", toTimestamp(entity.updatedAt()))
                .update();
    }

    public Optional<AgentRunEntity> findById(String runId) {
        return jdbc.sql("SELECT * FROM agent_run WHERE run_id = :runId")
                .param("runId", runId)
                .query(ROW_MAPPER)
                .optional();
    }

    /**
     * 原子抢占租约并递增 Fencing Token (epoch = epoch + 1)。
     * 修复 P0-1：强校验 (lease_expire_at IS NULL OR lease_expire_at <= :now) 且排除 WAITING_APPROVAL，
     * 防止并发重复投递把仍在健康运行的 Worker 踢掉。
     */
    public Optional<Long> tryClaimLease(String runId, long expectedEpoch, String workerId, Duration leaseDuration) {
        Instant now = Instant.now();
        Instant expireAt = now.plus(leaseDuration);
        int updated = jdbc.sql("""
                UPDATE agent_run
                   SET lease_owner = :workerId,
                       lease_expire_at = :expireAt,
                       next_trigger_at = NULL,
                       epoch = epoch + 1,
                       updated_at = :now
                 WHERE run_id = :runId
                   AND epoch = :expectedEpoch
                   AND status NOT IN ('COMPLETED', 'CANCELLED', 'FAILED', 'WAITING_APPROVAL')
                   AND (lease_expire_at IS NULL OR lease_expire_at <= :now)
                """)
                .param("workerId", workerId)
                .param("expireAt", toTimestamp(expireAt))
                .param("now", toTimestamp(now))
                .param("runId", runId)
                .param("expectedEpoch", expectedEpoch)
                .update();
        return updated == 1 ? Optional.of(expectedEpoch + 1) : Optional.empty();
    }

    /**
     * 受 Fencing Token 保护的“限流延迟重试泊车”：释放当前租约并记录 next_trigger_at，绝不把可重试限流误判为 FAILED。
     */
    public void parkForDelayedRetryFenced(String runId, long expectedEpoch, Instant nextTriggerAt, String reason) {
        Instant now = Instant.now();
        int updated = jdbc.sql("""
                UPDATE agent_run
                   SET lease_owner = NULL,
                       lease_expire_at = NULL,
                       next_trigger_at = :nextTriggerAt,
                       termination_reason = :reason,
                       updated_at = :now
                 WHERE run_id = :runId
                   AND epoch = :expectedEpoch
                   AND status NOT IN ('COMPLETED', 'CANCELLED', 'FAILED')
                """)
                .param("nextTriggerAt", toTimestamp(nextTriggerAt))
                .param("reason", reason)
                .param("now", toTimestamp(now))
                .param("runId", runId)
                .param("expectedEpoch", expectedEpoch)
                .update();
        if (updated == 0) {
            throw new StaleEpochException(runId, expectedEpoch, "parkForDelayedRetry(" + reason + ")");
        }
    }

    public List<AgentRunEntity> findDueDelayedRuns(Instant now, int limit) {
        return jdbc.sql("""
                SELECT * FROM agent_run
                 WHERE status IN ('TRIAGING', 'INVESTIGATING', 'EXECUTING_ACTION', 'VERIFYING')
                   AND lease_owner IS NULL
                   AND next_trigger_at IS NOT NULL
                   AND next_trigger_at <= :now
                 ORDER BY next_trigger_at ASC
                 LIMIT :limit
                """)
                .param("now", toTimestamp(now))
                .param("limit", limit)
                .query(ROW_MAPPER)
                .list();
    }

    /**
     * 心跳租约续期（严格校验 epoch 与 leaseOwner）。
     */
    public boolean renewLease(String runId, long expectedEpoch, String workerId, Duration leaseDuration) {
        Instant now = Instant.now();
        int updated = jdbc.sql("""
                UPDATE agent_run
                   SET lease_expire_at = :expireAt,
                       updated_at = :now
                 WHERE run_id = :runId
                   AND epoch = :expectedEpoch
                   AND lease_owner = :workerId
                   AND status NOT IN ('COMPLETED', 'CANCELLED', 'FAILED', 'WAITING_APPROVAL')
                """)
                .param("expireAt", toTimestamp(now.plus(leaseDuration)))
                .param("now", toTimestamp(now))
                .param("runId", runId)
                .param("expectedEpoch", expectedEpoch)
                .param("workerId", workerId)
                .update();
        return updated == 1;
    }

    /**
     * 强制设置租约过期（主要用于集成测试模拟 Worker 宕机后 Reconciler 立即接管）。
     */
    public void forceExpireLease(String runId, Instant expiredAt) {
        jdbc.sql("UPDATE agent_run SET lease_expire_at = :expiredAt WHERE run_id = :runId")
                .param("expiredAt", toTimestamp(expiredAt))
                .param("runId", runId)
                .update();
    }

    /**
     * 受 Fencing Token (epoch) 保护的状态机原子转移。
     * 若当前 epoch 已被其他 Worker 抢占递增，则原子拒绝并抛出 StaleEpochException！
     */
    public void transitionStatusFenced(
            String runId,
            long expectedEpoch,
            RunStatus fromStatus,
            RunStatus toStatus,
            String currentNode,
            int currentStep,
            int tokensUsed,
            String terminationReason,
            String resultJson,
            Instant nextTriggerAt,
            boolean clearLease
    ) {
        if (!fromStatus.canTransitionTo(toStatus)) {
            throw new IllegalStateException("Illegal RunStatus transition: " + fromStatus + " -> " + toStatus);
        }
        Instant now = Instant.now();
        int updated = jdbc.sql("""
                UPDATE agent_run
                   SET status = :toStatus,
                       current_node = :currentNode,
                       current_step = :currentStep,
                       tokens_used = :tokensUsed,
                       termination_reason = :terminationReason,
                       result_json = :resultJson,
                       next_trigger_at = :nextTriggerAt,
                       lease_owner = CASE WHEN :clearLease THEN NULL ELSE lease_owner END,
                       lease_expire_at = CASE WHEN :clearLease THEN NULL ELSE lease_expire_at END,
                       updated_at = :now
                 WHERE run_id = :runId
                   AND epoch = :expectedEpoch
                   AND status = :fromStatus
                """)
                .param("toStatus", toStatus.name())
                .param("currentNode", currentNode)
                .param("currentStep", currentStep)
                .param("tokensUsed", tokensUsed)
                .param("terminationReason", terminationReason)
                .param("resultJson", resultJson)
                .param("nextTriggerAt", toTimestamp(nextTriggerAt))
                .param("clearLease", clearLease)
                .param("now", toTimestamp(now))
                .param("runId", runId)
                .param("expectedEpoch", expectedEpoch)
                .param("fromStatus", fromStatus.name())
                .update();

        if (updated == 0) {
            throw new StaleEpochException(runId, expectedEpoch,
                    "transitionStatus(" + fromStatus + "->" + toStatus + ")");
        }
    }

    /**
     * 人工审批唤醒/取消专用状态转移（不依赖旧 Worker 的 epoch，由原子条件 status = WAITING_APPROVAL 保护，并递增 epoch）。
     * lease_owner 与 lease_expire_at 均置 NULL，确保唤醒后立即被 tryClaimLease 零时钟竞态抢占。
     */
    public boolean transitionFromWaitingApproval(String runId, RunStatus targetStatus, String reason) {
        Instant now = Instant.now();
        int updated = jdbc.sql("""
                UPDATE agent_run
                   SET status = :targetStatus,
                       current_node = :targetStatus,
                       epoch = epoch + 1,
                       lease_owner = NULL,
                       lease_expire_at = NULL,
                       next_trigger_at = NULL,
                       termination_reason = :reason,
                       updated_at = :now
                 WHERE run_id = :runId
                   AND status = 'WAITING_APPROVAL'
                """)
                .param("targetStatus", targetStatus.name())
                .param("reason", reason)
                .param("now", toTimestamp(now))
                .param("runId", runId)
                .update();
        return updated == 1;
    }

    public List<AgentRunEntity> findExpiredActiveRuns(Instant now, int limit) {
        return jdbc.sql("""
                SELECT * FROM agent_run
                 WHERE status IN ('TRIAGING', 'INVESTIGATING', 'EXECUTING_ACTION', 'VERIFYING')
                   AND lease_expire_at IS NOT NULL
                   AND lease_expire_at <= :now
                 ORDER BY lease_expire_at ASC
                 LIMIT :limit
                """)
                .param("now", toTimestamp(now))
                .param("limit", limit)
                .query(ROW_MAPPER)
                .list();
    }

    public List<AgentRunEntity> findResumingRuns(int limit) {
        return jdbc.sql("""
                SELECT * FROM agent_run
                 WHERE status = 'RESUMING'
                 ORDER BY updated_at ASC
                 LIMIT :limit
                """)
                .param("limit", limit)
                .query(ROW_MAPPER)
                .list();
    }

    public boolean verifyEpoch(String runId, long expectedEpoch) {
        Long count = jdbc.sql("SELECT COUNT(1) FROM agent_run WHERE run_id = :runId AND epoch = :epoch")
                .param("runId", runId)
                .param("epoch", expectedEpoch)
                .query(Long.class)
                .single();
        return count != null && count == 1L;
    }

    private static Timestamp toTimestamp(Instant instant) {
        return instant == null ? null : Timestamp.from(instant);
    }

    private static Instant toInstant(Timestamp ts) {
        return ts == null ? null : ts.toInstant();
    }
}
