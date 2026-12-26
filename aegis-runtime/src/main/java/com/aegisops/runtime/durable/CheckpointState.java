package com.aegisops.runtime.durable;

import java.util.List;
import java.util.Set;

/**
 * 持久化到 agent_checkpoint.state_json 的结构化状态快照。
 * <p>
 * 遵循分层上下文工程原则：只存结构化状态摘要、已见工具签名与待审批引用，绝不存原始 MB 级大日志。
 */
public record CheckpointState(
        String triageMetricsJson,
        String triageLogsJson,
        Set<String> seenToolSignatures,
        List<String> hypothesisNotes,
        String pendingApprovalId
) {
}
