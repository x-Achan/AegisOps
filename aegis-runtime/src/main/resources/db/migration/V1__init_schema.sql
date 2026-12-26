-- ============================================================================
-- AegisOps Durable Agent Runtime Core Schema (MySQL 8.0+)
-- 核心设计要点：
--   1. agent_run.epoch 作为单调递增 Fencing Token，防止 Worker GC 暂停导致的脑裂写脏
--   2. agent_step_log 使用 (run_id, step_seq, sub_key) 实现并行子分支确定性寻址
--   3. agent_step_log.idempotency_key + exec_status(DISPATCHING->SUCCEEDED) 实现两阶段防重放幂等
-- ============================================================================

CREATE DATABASE IF NOT EXISTS aegis_ops
    DEFAULT CHARACTER SET utf8mb4
    DEFAULT COLLATE utf8mb4_0900_ai_ci;

USE aegis_ops;

-- 1. 任务主表：承载状态机当前态、分布式租约、Fencing Token 与预算护栏
CREATE TABLE IF NOT EXISTS agent_run (
    run_id               VARCHAR(64)  NOT NULL COMMENT '全局唯一执行ID',
    incident_fingerprint VARCHAR(128) NOT NULL COMMENT '告警指纹(service:alertGroup)',
    service_name         VARCHAR(64)  NOT NULL COMMENT '目标微服务名(如 zhiguang-community)',
    alert_title          VARCHAR(255) NOT NULL COMMENT '告警标题',
    request_json         JSON         NOT NULL COMMENT '原始告警载荷',
    status               VARCHAR(32)  NOT NULL COMMENT '状态枚举(CREATED/TRIAGING/INVESTIGATING/WAITING_APPROVAL/RESUMING/EXECUTING_ACTION/VERIFYING/COMPLETED/CANCELLED/FAILED)',
    current_node         VARCHAR(64)  NOT NULL DEFAULT 'INIT' COMMENT '当前状态机节点',
    epoch                BIGINT       NOT NULL DEFAULT 1 COMMENT 'Fencing Token，每次抢占/恢复单调递增防脑裂',
    lease_owner          VARCHAR(64)           DEFAULT NULL COMMENT '当前持有租约的Worker实例ID',
    lease_expire_at      DATETIME(3)           DEFAULT NULL COMMENT '租约过期时间(Reconciler扫表兜底依据)',
    next_trigger_at      DATETIME(3)           DEFAULT NULL COMMENT '延迟重试/审批超时触发时间',
    token_budget         INT          NOT NULL DEFAULT 20000 COMMENT '单任务Token硬预算上限',
    tokens_used          INT          NOT NULL DEFAULT 0 COMMENT '已累计真实消耗Token',
    max_steps            INT          NOT NULL DEFAULT 8 COMMENT 'ReAct最大推理步数上限',
    current_step         INT          NOT NULL DEFAULT 0 COMMENT '当前已推进步数',
    workflow_version     VARCHAR(32)  NOT NULL DEFAULT 'v1' COMMENT '工作流版本号(保障跨发版兼容)',
    result_json          JSON                  DEFAULT NULL COMMENT '最终诊断报告或失败摘要',
    created_at           DATETIME(3)  NOT NULL DEFAULT CURRENT_TIMESTAMP(3),
    updated_at           DATETIME(3)  NOT NULL DEFAULT CURRENT_TIMESTAMP(3) ON UPDATE CURRENT_TIMESTAMP(3),
    PRIMARY KEY (run_id),
    KEY idx_status_lease (status, lease_expire_at),
    KEY idx_status_trigger (status, next_trigger_at),
    KEY idx_fingerprint_created (incident_fingerprint, created_at)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COMMENT='Agent执行任务主表';

-- 2. 节点检查点表：仅存结构化假设板、压缩摘要与Artifact指针，绝不存原始大日志
CREATE TABLE IF NOT EXISTS agent_checkpoint (
    id          BIGINT      NOT NULL AUTO_INCREMENT,
    run_id      VARCHAR(64) NOT NULL COMMENT '关联执行ID',
    step_seq    INT         NOT NULL COMMENT '步骤序号',
    epoch       BIGINT      NOT NULL COMMENT '写入时的Fencing Token',
    node_name   VARCHAR(64) NOT NULL COMMENT '节点名称',
    state_json  JSON        NOT NULL COMMENT '结构化上下文快照(HypothesisBoard + 压缩记忆 + artifact指针)',
    created_at  DATETIME(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3),
    PRIMARY KEY (id),
    UNIQUE KEY uk_run_step (run_id, step_seq),
    KEY idx_run_created (run_id, created_at)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COMMENT='Agent持久化检查点表';

-- 3. 确定性步骤日志表：支持并行分支级增量Replay与Write-Ahead两阶段写幂等
CREATE TABLE IF NOT EXISTS agent_step_log (
    id                BIGINT       NOT NULL AUTO_INCREMENT,
    run_id            VARCHAR(64)  NOT NULL COMMENT '关联执行ID',
    step_seq          INT          NOT NULL COMMENT '主步骤序号',
    sub_key           VARCHAR(128) NOT NULL DEFAULT 'main' COMMENT '确定性子分支标识(如 mcp:prom_metrics 或 tool_call_id)',
    epoch             BIGINT       NOT NULL COMMENT '执行时的Fencing Token',
    step_type         VARCHAR(32)  NOT NULL COMMENT 'LLM_CALL/TOOL_READ/TOOL_WRITE/SANDBOX_RUN',
    tool_name         VARCHAR(128)          DEFAULT NULL COMMENT '工具名称(仅Tool/Sandbox步骤)',
    idempotency_key   VARCHAR(128) NOT NULL COMMENT '确定性幂等键SHA-256',
    exec_status       VARCHAR(32)  NOT NULL COMMENT 'DISPATCHING/SUCCEEDED/FAILED',
    request_digest    TEXT                  DEFAULT NULL COMMENT '脱敏请求摘要或入参JSON',
    result_ref        MEDIUMTEXT            DEFAULT NULL COMMENT '结构化结果或Artifact引用',
    prompt_tokens     INT          NOT NULL DEFAULT 0,
    completion_tokens INT          NOT NULL DEFAULT 0,
    latency_ms        BIGINT       NOT NULL DEFAULT 0,
    error_message     VARCHAR(512)          DEFAULT NULL,
    created_at        DATETIME(3)  NOT NULL DEFAULT CURRENT_TIMESTAMP(3),
    updated_at        DATETIME(3)  NOT NULL DEFAULT CURRENT_TIMESTAMP(3) ON UPDATE CURRENT_TIMESTAMP(3),
    PRIMARY KEY (id),
    UNIQUE KEY uk_run_step_sub (run_id, step_seq, sub_key),
    UNIQUE KEY uk_idem_key (idempotency_key),
    KEY idx_run_status (run_id, exec_status)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COMMENT='Agent确定性步骤与幂等日志表';

-- 4. 人工审批表(Human-in-the-Loop)：高危写动作强制挂起落盘
CREATE TABLE IF NOT EXISTS agent_approval (
    approval_id        VARCHAR(64)  NOT NULL COMMENT '审批单ID',
    run_id             VARCHAR(64)  NOT NULL COMMENT '关联执行ID',
    step_seq           INT          NOT NULL COMMENT '触发审批的步骤序号',
    risk_level         VARCHAR(32)  NOT NULL COMMENT '工具风险等级(L2_HIGH_WRITE)',
    proposed_tool      VARCHAR(128) NOT NULL COMMENT '拟执行的高危工具名',
    proposed_args_json JSON         NOT NULL COMMENT '拟执行的工具入参',
    idempotency_key    VARCHAR(128) NOT NULL COMMENT '透传给下游Action MCP的幂等键',
    reason             VARCHAR(512) NOT NULL COMMENT 'Agent给出的变更理由与证据摘要',
    decision           VARCHAR(32)  NOT NULL DEFAULT 'PENDING' COMMENT 'PENDING/APPROVED/REJECTED/EXPIRED',
    approver           VARCHAR(64)           DEFAULT NULL COMMENT '审批人',
    comment            VARCHAR(512)          DEFAULT NULL COMMENT '审批意见',
    expire_at          DATETIME(3)  NOT NULL COMMENT '审批超时升级时间',
    decided_at         DATETIME(3)           DEFAULT NULL COMMENT '审批决策时间',
    created_at         DATETIME(3)  NOT NULL DEFAULT CURRENT_TIMESTAMP(3),
    PRIMARY KEY (approval_id),
    UNIQUE KEY uk_approval_idem (idempotency_key),
    KEY idx_run_decision (run_id, decision),
    KEY idx_decision_expire (decision, expire_at)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COMMENT='高危写动作人工审批单表';
