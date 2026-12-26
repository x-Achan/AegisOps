package com.aegisops.runtime.persistence;

import com.aegisops.runtime.durable.StaleEpochException;
import org.springframework.jdbc.core.RowMapper;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;
import org.springframework.transaction.annotation.Transactional;

import java.sql.Timestamp;
import java.time.Instant;
import java.util.Optional;

/**
 * agent_checkpoint 表数据访问层：每次写入均在同一微事务内校验 agent_run.epoch 防脑裂写脏。
 */
@Repository
public class AgentCheckpointRepository {

    private static final RowMapper<AgentCheckpointEntity> ROW_MAPPER = (rs, rowNum) -> new AgentCheckpointEntity(
            rs.getLong("id"),
            rs.getString("run_id"),
            rs.getInt("step_seq"),
            rs.getLong("epoch"),
            rs.getString("node_name"),
            rs.getString("state_json"),
            rs.getTimestamp("created_at").toInstant()
    );

    private final JdbcClient jdbc;
    private final AgentRunRepository runRepository;

    public AgentCheckpointRepository(JdbcClient jdbc, AgentRunRepository runRepository) {
        this.jdbc = jdbc;
        this.runRepository = runRepository;
    }

    @Transactional
    public void saveCheckpointFenced(String runId, int stepSeq, long expectedEpoch, String nodeName, String stateJson) {
        if (!runRepository.verifyEpoch(runId, expectedEpoch)) {
            throw new StaleEpochException(runId, expectedEpoch, "saveCheckpoint(step=" + stepSeq + ")");
        }

        int updated = jdbc.sql("""
                UPDATE agent_checkpoint
                   SET epoch = :epoch,
                       node_name = :nodeName,
                       state_json = :stateJson
                 WHERE run_id = :runId
                   AND step_seq = :stepSeq
                """)
                .param("epoch", expectedEpoch)
                .param("nodeName", nodeName)
                .param("stateJson", stateJson)
                .param("runId", runId)
                .param("stepSeq", stepSeq)
                .update();

        if (updated == 0) {
            jdbc.sql("""
                    INSERT INTO agent_checkpoint (run_id, step_seq, epoch, node_name, state_json, created_at)
                    VALUES (:runId, :stepSeq, :epoch, :nodeName, :stateJson, :createdAt)
                    """)
                    .param("runId", runId)
                    .param("stepSeq", stepSeq)
                    .param("epoch", expectedEpoch)
                    .param("nodeName", nodeName)
                    .param("stateJson", stateJson)
                    .param("createdAt", Timestamp.from(Instant.now()))
                    .update();
        }
    }

    public Optional<AgentCheckpointEntity> findLatest(String runId) {
        return jdbc.sql("""
                SELECT * FROM agent_checkpoint
                 WHERE run_id = :runId
                 ORDER BY step_seq DESC
                 LIMIT 1
                """)
                .param("runId", runId)
                .query(ROW_MAPPER)
                .optional();
    }
}
