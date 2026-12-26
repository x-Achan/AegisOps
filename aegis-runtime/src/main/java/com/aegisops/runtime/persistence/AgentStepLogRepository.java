package com.aegisops.runtime.persistence;

import com.aegisops.common.enums.StepExecStatus;
import com.aegisops.common.enums.StepType;
import com.aegisops.runtime.durable.StaleEpochException;
import org.springframework.jdbc.core.RowMapper;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;
import org.springframework.transaction.annotation.Transactional;

import java.sql.Timestamp;
import java.time.Instant;
import java.util.List;
import java.util.Optional;

/**
 * agent_step_log 表数据访问层：
 * - 基于 (run_id, step_seq, sub_key) 实现并行子分支确定性寻址与增量 Replay；
 * - 基于 DISPATCHING -> SUCCEEDED 两阶段状态实现 Write-Ahead Intent 写幂等。
 */
@Repository
public class AgentStepLogRepository {

    private static final RowMapper<AgentStepLogEntity> ROW_MAPPER = (rs, rowNum) -> new AgentStepLogEntity(
            rs.getLong("id"),
            rs.getString("run_id"),
            rs.getInt("step_seq"),
            rs.getString("sub_key"),
            rs.getLong("epoch"),
            StepType.valueOf(rs.getString("step_type")),
            rs.getString("tool_name"),
            rs.getString("idempotency_key"),
            StepExecStatus.valueOf(rs.getString("exec_status")),
            rs.getString("request_digest"),
            rs.getString("result_ref"),
            rs.getInt("prompt_tokens"),
            rs.getInt("completion_tokens"),
            rs.getLong("latency_ms"),
            rs.getString("error_message"),
            rs.getTimestamp("created_at").toInstant(),
            rs.getTimestamp("updated_at").toInstant()
    );

    private final JdbcClient jdbc;
    private final AgentRunRepository runRepository;

    public AgentStepLogRepository(JdbcClient jdbc, AgentRunRepository runRepository) {
        this.jdbc = jdbc;
        this.runRepository = runRepository;
    }

    public Optional<AgentStepLogEntity> findStep(String runId, int stepSeq, String subKey) {
        return jdbc.sql("""
                SELECT * FROM agent_step_log
                 WHERE run_id = :runId
                   AND step_seq = :stepSeq
                   AND sub_key = :subKey
                """)
                .param("runId", runId)
                .param("stepSeq", stepSeq)
                .param("subKey", subKey)
                .query(ROW_MAPPER)
                .optional();
    }

    public List<AgentStepLogEntity> findAllByRunId(String runId) {
        return jdbc.sql("""
                SELECT * FROM agent_step_log
                 WHERE run_id = :runId
                 ORDER BY step_seq ASC, id ASC
                """)
                .param("runId", runId)
                .query(ROW_MAPPER)
                .list();
    }

    @Transactional
    public void upsertDispatchingFenced(
            String runId,
            int stepSeq,
            String subKey,
            long expectedEpoch,
            StepType stepType,
            String toolName,
            String idempotencyKey,
            String requestDigest
    ) {
        if (!runRepository.verifyEpoch(runId, expectedEpoch)) {
            throw new StaleEpochException(runId, expectedEpoch, "upsertDispatching(" + stepSeq + ":" + subKey + ")");
        }

        Instant now = Instant.now();
        Optional<AgentStepLogEntity> existing = findStep(runId, stepSeq, subKey);
        if (existing.isPresent()) {
            jdbc.sql("""
                    UPDATE agent_step_log
                       SET epoch = :epoch,
                           exec_status = 'DISPATCHING',
                           error_message = NULL,
                           updated_at = :now
                     WHERE run_id = :runId
                       AND step_seq = :stepSeq
                       AND sub_key = :subKey
                       AND exec_status <> 'SUCCEEDED'
                    """)
                    .param("epoch", expectedEpoch)
                    .param("now", Timestamp.from(now))
                    .param("runId", runId)
                    .param("stepSeq", stepSeq)
                    .param("subKey", subKey)
                    .update();
            return;
        }

        jdbc.sql("""
                INSERT INTO agent_step_log (
                    run_id, step_seq, sub_key, epoch, step_type, tool_name,
                    idempotency_key, exec_status, request_digest, created_at, updated_at
                ) VALUES (
                    :runId, :stepSeq, :subKey, :epoch, :stepType, :toolName,
                    :idempotencyKey, 'DISPATCHING', :requestDigest, :now, :now
                )
                """)
                .param("runId", runId)
                .param("stepSeq", stepSeq)
                .param("subKey", subKey)
                .param("epoch", expectedEpoch)
                .param("stepType", stepType.name())
                .param("toolName", toolName)
                .param("idempotencyKey", idempotencyKey)
                .param("requestDigest", requestDigest)
                .param("now", Timestamp.from(now))
                .update();
    }

    @Transactional
    public void markSucceededFenced(
            String runId,
            int stepSeq,
            String subKey,
            long expectedEpoch,
            String resultRef,
            int promptTokens,
            int completionTokens,
            long latencyMs
    ) {
        if (!runRepository.verifyEpoch(runId, expectedEpoch)) {
            throw new StaleEpochException(runId, expectedEpoch, "markStepSucceeded(" + stepSeq + ":" + subKey + ")");
        }
        jdbc.sql("""
                UPDATE agent_step_log
                   SET epoch = :epoch,
                       exec_status = 'SUCCEEDED',
                       result_ref = :resultRef,
                       prompt_tokens = :promptTokens,
                       completion_tokens = :completionTokens,
                       latency_ms = :latencyMs,
                       error_message = NULL,
                       updated_at = :now
                 WHERE run_id = :runId
                   AND step_seq = :stepSeq
                   AND sub_key = :subKey
                """)
                .param("epoch", expectedEpoch)
                .param("resultRef", resultRef)
                .param("promptTokens", promptTokens)
                .param("completionTokens", completionTokens)
                .param("latencyMs", latencyMs)
                .param("now", Timestamp.from(Instant.now()))
                .param("runId", runId)
                .param("stepSeq", stepSeq)
                .param("subKey", subKey)
                .update();
    }

    @Transactional
    public void markFailedFenced(
            String runId,
            int stepSeq,
            String subKey,
            long expectedEpoch,
            String resultRef,
            String errorMessage,
            long latencyMs
    ) {
        if (!runRepository.verifyEpoch(runId, expectedEpoch)) {
            throw new StaleEpochException(runId, expectedEpoch, "markStepFailed(" + stepSeq + ":" + subKey + ")");
        }
        String safeErr = errorMessage != null && errorMessage.length() > 500
                ? errorMessage.substring(0, 500) : errorMessage;
        jdbc.sql("""
                UPDATE agent_step_log
                   SET epoch = :epoch,
                       exec_status = 'FAILED',
                       result_ref = :resultRef,
                       error_message = :errorMessage,
                       latency_ms = :latencyMs,
                       updated_at = :now
                 WHERE run_id = :runId
                   AND step_seq = :stepSeq
                   AND sub_key = :subKey
                """)
                .param("epoch", expectedEpoch)
                .param("resultRef", resultRef)
                .param("errorMessage", safeErr)
                .param("latencyMs", latencyMs)
                .param("now", Timestamp.from(Instant.now()))
                .param("runId", runId)
                .param("stepSeq", stepSeq)
                .param("subKey", subKey)
                .update();
    }
}
