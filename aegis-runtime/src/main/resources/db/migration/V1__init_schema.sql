-- ============================================================================
-- AegisOps Durable Agent Runtime Core Schema (MySQL 8.0+ / H2 MySQL Mode)
-- 核心设计要点：
--   1. agent_run.epoch 作为单调递增 Fencing Token，防止 Worker GC 暂停导致的脑裂写脏
--   2. agent_step_log 使用 (run_id, step_seq, sub_key) 实现并行子分支确定性寻址
--   3. agent_step_log.idempotency_key + exec_status(DISPATCHING->SUCCEEDED) 实现两阶段防重放幂等
--   4. 索引采用表内 KEY 声明，保证 CREATE TABLE IF NOT EXISTS 在 MySQL 8.0 与 H2(MySQL模式) 双端幂等执行
-- ============================================================================

-- 1. 任务主表：承载状态机当前态、分布式租约、Fencing Token 与预算护栏
CREATE TABLE IF NOT EXISTS agent_run (
    run_id               VARCHAR(64)  NOT NULL,
    incident_fingerprint VARCHAR(128) NOT NULL,
    service_name         VARCHAR(64)  NOT NULL,
    alert_title          VARCHAR(255) NOT NULL,
    request_json         TEXT         NOT NULL,
    status               VARCHAR(32)  NOT NULL,
    current_node         VARCHAR(64)  NOT NULL DEFAULT 'INIT',
    epoch                BIGINT       NOT NULL DEFAULT 1,
    lease_owner          VARCHAR(64)           DEFAULT NULL,
    lease_expire_at      TIMESTAMP(3)          DEFAULT NULL,
    next_trigger_at      TIMESTAMP(3)          DEFAULT NULL,
    token_budget         INT          NOT NULL DEFAULT 20000,
    tokens_used          INT          NOT NULL DEFAULT 0,
    max_steps            INT          NOT NULL DEFAULT 8,
    current_step         INT          NOT NULL DEFAULT 0,
    workflow_version     VARCHAR(32)  NOT NULL DEFAULT 'v1',
    termination_reason   VARCHAR(128)          DEFAULT NULL,
    result_json          MEDIUMTEXT            DEFAULT NULL,
    created_at           TIMESTAMP(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3),
    updated_at           TIMESTAMP(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3),
    PRIMARY KEY (run_id),
    KEY idx_agent_run_status_lease (status, lease_expire_at),
    KEY idx_agent_run_status_trigger (status, next_trigger_at),
    KEY idx_agent_run_fp_created (incident_fingerprint, created_at)
);

-- 2. 节点检查点表：仅存结构化假设板、压缩摘要与 Artifact 指针，绝不存原始大日志
CREATE TABLE IF NOT EXISTS agent_checkpoint (
    id          BIGINT       NOT NULL AUTO_INCREMENT,
    run_id      VARCHAR(64)  NOT NULL,
    step_seq    INT          NOT NULL,
    epoch       BIGINT       NOT NULL,
    node_name   VARCHAR(64)  NOT NULL,
    state_json  MEDIUMTEXT   NOT NULL,
    created_at  TIMESTAMP(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3),
    PRIMARY KEY (id),
    CONSTRAINT uk_checkpoint_run_step UNIQUE (run_id, step_seq),
    KEY idx_checkpoint_run_created (run_id, created_at)
);

-- 3. 确定性步骤日志表：支持并行分支级增量 Replay 与 Write-Ahead 两阶段写幂等
CREATE TABLE IF NOT EXISTS agent_step_log (
    id                BIGINT       NOT NULL AUTO_INCREMENT,
    run_id            VARCHAR(64)  NOT NULL,
    step_seq          INT          NOT NULL,
    sub_key           VARCHAR(128) NOT NULL DEFAULT 'main',
    epoch             BIGINT       NOT NULL,
    step_type         VARCHAR(32)  NOT NULL,
    tool_name         VARCHAR(128)          DEFAULT NULL,
    idempotency_key   VARCHAR(128) NOT NULL,
    exec_status       VARCHAR(32)  NOT NULL,
    request_digest    TEXT                  DEFAULT NULL,
    result_ref        MEDIUMTEXT            DEFAULT NULL,
    prompt_tokens     INT          NOT NULL DEFAULT 0,
    completion_tokens INT          NOT NULL DEFAULT 0,
    latency_ms        BIGINT       NOT NULL DEFAULT 0,
    error_message     VARCHAR(512)          DEFAULT NULL,
    created_at        TIMESTAMP(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3),
    updated_at        TIMESTAMP(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3),
    PRIMARY KEY (id),
    CONSTRAINT uk_step_run_step_sub UNIQUE (run_id, step_seq, sub_key),
    CONSTRAINT uk_step_idem_key UNIQUE (idempotency_key),
    KEY idx_step_run_status (run_id, exec_status)
);

-- 4. 人工审批表 (Human-in-the-Loop)：高危写动作强制挂起落盘
CREATE TABLE IF NOT EXISTS agent_approval (
    approval_id        VARCHAR(64)  NOT NULL,
    run_id             VARCHAR(64)  NOT NULL,
    step_seq           INT          NOT NULL,
    sub_key            VARCHAR(128) NOT NULL,
    risk_level         VARCHAR(32)  NOT NULL,
    proposed_tool      VARCHAR(128) NOT NULL,
    proposed_args_json TEXT         NOT NULL,
    idempotency_key    VARCHAR(128) NOT NULL,
    reason             TEXT         NOT NULL,
    decision           VARCHAR(32)  NOT NULL DEFAULT 'PENDING',
    approver           VARCHAR(64)           DEFAULT NULL,
    comment            VARCHAR(512)          DEFAULT NULL,
    expire_at          TIMESTAMP(3) NOT NULL,
    decided_at         TIMESTAMP(3)          DEFAULT NULL,
    created_at         TIMESTAMP(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3),
    PRIMARY KEY (approval_id),
    CONSTRAINT uk_approval_idem UNIQUE (idempotency_key),
    KEY idx_approval_run_decision (run_id, decision),
    KEY idx_approval_decision_expire (decision, expire_at)
);
