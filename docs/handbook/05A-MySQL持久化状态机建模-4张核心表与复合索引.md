# 05A - MySQL 持久化状态机建模：4 张核心表、复合索引与短事务铁律

> **所属卷**：第三卷 · MySQL 持久化内核、Redis 高阶治理与异步安全底座  
> **阅读难度**：★★☆☆☆（打牢 Durable Execution 数据库建模与 InnoDB 索引地基）  
> **前置阅读**：[04B-确定性幂等算法-CanonicalJSON规范化与RunStatus显式状态机.md](./04B-确定性幂等算法-CanonicalJSON规范化与RunStatus显式状态机.md)

---

## 本课源码定位导航表

| 涉及文件（相对仓库根目录） | 核心对象 | 关键内容 | 起止行号 |
| :--- | :--- | :--- | :---: |
| `aegis-runtime/src/main/resources/db/migration/V1__init_schema.sql` | MySQL 4 张核心表 DDL | `agent_run` / `agent_checkpoint` / `agent_step_log` / `agent_approval` | L1–L98 |
| `aegis-runtime/src/main/java/com/aegisops/runtime/persistence/AgentRunRepository.java` | 主表访问层 | `insert()` / `findExpiredActiveRuns()` / `findDueDelayedRuns()` / `findResumingRuns()` | L47–L90, L145–L160, L275–L300 |
| `aegis-runtime/src/main/java/com/aegisops/runtime/persistence/AgentCheckpointRepository.java` | 检查点表访问层 | `saveCheckpointFenced()` / `findLatest()` | L1–L84 |
| `aegis-runtime/src/main/resources/application.yml` | 数据源与 HikariCP 配置 | `spring.datasource.hikari.*` 与 `spring.sql.init.*` | L7–L22 |

---

## 一、零基础通识课：什么是 Durable Execution（持久化执行）？

传统 Web 接口（比如《知光社区》发一篇帖子）跑一次只要 **30 毫秒**——如果服务器刚好在这 30 毫秒内宕机，前端报错刷新重试一下就行。

但一个生产级 AI Agent 诊断+自愈任务要跑 **30 秒 ~ 15 分钟**（包含多次大模型推理、多路工具调用、甚至中途挂起等人类 SRE 审批 10 分钟）！如果只把进度存在 JVM 内存里：
- 服务一发版重启 / K8s 缩容 / 进程 OOM，正在跑的所有任务全部灰飞烟灭；
- 已经花掉的 8000 Token 大模型费用白烧了，重启重跑还要再花一遍钱；
- 更可怕的是：如果已经调了外部变更接口却没来得及记账就宕机，重跑会把生产版本回滚两遍！

**Durable Execution（持久化执行，代表框架如 Temporal / DBOS）的核心思想只有一句话：**
> **把程序运行时的“关键状态”和“每一步有副作用/花钱的外部调用结果”，像单机游戏过关存档一样实时落盘到可靠数据库（MySQL）中；内存随时可死，数据库永生！**

---

## 二、反例推演：在 `@Transactional` 事务里调 LLM 会发生什么惨剧？

```java
// ❌ 极其致命的新手反例：一把 @Transactional 包住整个诊断方法！
@Transactional
public DiagnosisReport diagnose(IncidentRequest req) {
    runRepo.insert(entity);                 // 1. 占用 1 条 HikariCP 数据库连接，开启 MySQL 事务并加行锁
    String res = chatModel.call(prompt);    // 2. 阻塞等待 DeepSeek 网络回包 8 秒！数据库连接一直干占着不放！
    stepRepo.insert(stepLog);               // 3. 8 秒后才提交事务释放连接
}
```
- **怎么崩**：看 `application.yml:14` 我们的 `hikari.maximum-pool-size: 20`。只要同时涌进来 20 个诊断请求，20 条数据库连接瞬间全被 8 秒的 LLM 等待占死！第 21 个请求（哪怕只是查一条审批单的 1ms 简单查询！）等满 `connection-timeout: 5000` 直接报 `SQLTransientConnectionException: aegis-hikari-pool - Connection is not available`，整站接口雪崩！
- **✅ AegisOps 绝对铁律（短事务原则）**：**严禁在任何数据库事务内执行 LLM / MCP / Docker / HTTP 网络 I/O！** 每一步拆成：`[1ms 微事务落 DISPATCHING]` → `[事务外跑 5 秒网络 I/O]` → `[1ms 微事务落 SUCCEEDED]`！

---

## 三、完整 DDL 与索引逐列精读：`V1__init_schema.sql`（全量 98 行）

### 3.1 表 1：`agent_run`（任务主表，L11–L36）

```sql
CREATE TABLE IF NOT EXISTS agent_run (
    run_id               VARCHAR(64)  NOT NULL,       -- ① 业务主键：如 run-a1b2c3d4e5f6
    incident_fingerprint VARCHAR(128) NOT NULL,       -- ② 告警指纹（serviceName:alertGroup），供风暴聚合与 Kafka 分区键
    service_name         VARCHAR(64)  NOT NULL,
    alert_title          VARCHAR(255) NOT NULL,
    request_json         TEXT         NOT NULL,       -- ③ 原始入参快照：任何新节点接管恢复直接反序列化，无需外部重传
    status               VARCHAR(32)  NOT NULL,       -- ④ 显式状态机当前态（RunStatus 枚举名）
    current_node         VARCHAR(64)  NOT NULL DEFAULT 'INIT',
    epoch                BIGINT       NOT NULL DEFAULT 1, -- ⑤ ★ 单调递增 Fencing Token，防 GC 脑裂核心列！
    lease_owner          VARCHAR(64)           DEFAULT NULL, -- ⑥ 当前持有租约的 Worker ID（如 worker-7f8e9a）
    lease_expire_at      TIMESTAMP(3)          DEFAULT NULL, -- ⑦ ★ 毫秒精度租约过期时间（NULL 表示当前无主可抢占）
    next_trigger_at      TIMESTAMP(3)          DEFAULT NULL, -- ⑧ ★ 429/TPM 限流泊车唤醒时间（MySQL 真相源兜底 Redis ZSet！）
    token_budget         INT          NOT NULL DEFAULT 20000,
    tokens_used          INT          NOT NULL DEFAULT 0,
    max_steps            INT          NOT NULL DEFAULT 8,
    current_step         INT          NOT NULL DEFAULT 0,
    workflow_version     VARCHAR(32)  NOT NULL DEFAULT 'v1', -- ⑨ 预留工作流版本，支持未来灰度和多版本兼容 Replay
    termination_reason   VARCHAR(128)          DEFAULT NULL, -- ⑩ 终态/泊车原因码（如 WAITING_HUMAN_APPROVAL / DEAD_LOOP_CIRCUIT_BREAKER）
    result_json          MEDIUMTEXT            DEFAULT NULL, -- ⑪ 最终 DiagnosisReport JSON 快照（MEDIUMTEXT 最大 16MB）
    created_at           TIMESTAMP(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3),
    updated_at           TIMESTAMP(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3),
    PRIMARY KEY (run_id),
    KEY idx_agent_run_status_lease   (status, lease_expire_at),    -- ★ 索引 A
    KEY idx_agent_run_status_trigger (status, next_trigger_at),    -- ★ 索引 B
    KEY idx_agent_run_fp_created     (incident_fingerprint, created_at) -- ★ 索引 C
);
```

**逐条剖析 3 个复合索引的 `EXPLAIN` 命中原理（面试必问！）**：
- **索引 A `(status, lease_expire_at)`**：精准服务 `AgentRunRepository.findExpiredActiveRuns()`（L275）：
  ```sql
  SELECT * FROM agent_run
   WHERE status IN ('TRIAGING', 'INVESTIGATING', 'EXECUTING_ACTION', 'VERIFYING')
     AND lease_expire_at IS NOT NULL AND lease_expire_at <= :now
   ORDER BY lease_expire_at ASC LIMIT 20
  ```
  把 `status`（等值/IN）放最左列、范围查询 `lease_expire_at <= :now` 放第二列，完美符合 InnoDB **最左前缀匹配原则**！定时任务每 5 秒扫一次，只扫描那几行真正活跃且过期的记录，绝不碰表里几十万行已 `COMPLETED` 的历史归档数据！
- **索引 B `(status, next_trigger_at)`**：同理，精准服务 `findDueDelayedRuns()`（L145）扫到期泊车重试任务！
- **索引 C `(incident_fingerprint, created_at)`**：按同源故障指纹倒序查历史最近告警记录。
- **为什么索引都写在 `CREATE TABLE` 内部（`KEY idx_...`）而不是单独写 `CREATE INDEX`？**：因为 MySQL 8.0 并不支持 `CREATE INDEX IF NOT EXISTS` 语法！写成表内 `KEY` 声明后，每次 Spring Boot 启动执行 `V1__init_schema.sql` 在 **MySQL 8.0 和 H2（MySQL 兼容模式）** 双端都能 100% 幂等执行零报错！

---

### 3.2 表 2：`agent_checkpoint`（节点快照表，L39–L49）

```sql
CREATE TABLE IF NOT EXISTS agent_checkpoint (
    id          BIGINT       NOT NULL AUTO_INCREMENT,
    run_id      VARCHAR(64)  NOT NULL,
    step_seq    INT          NOT NULL,
    epoch       BIGINT       NOT NULL,
    node_name   VARCHAR(64)  NOT NULL,
    state_json  MEDIUMTEXT   NOT NULL,    -- 仅存精炼结构化 CheckpointState，绝不塞原始几十 MB 大日志！
    created_at  TIMESTAMP(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3),
    PRIMARY KEY (id),
    CONSTRAINT uk_checkpoint_run_step UNIQUE (run_id, step_seq), -- ★ 同一任务的同一步骤只保留最新一份快照
    KEY idx_checkpoint_run_created (run_id, created_at)
);
```
配合 `AgentCheckpointRepository.saveCheckpointFenced()`（L38–L73）：在 `@Transactional` 微事务内先调 `runRepository.verifyEpoch(runId, expectedEpoch)` 校验围栏令牌，通过后执行 `UPDATE ... WHERE run_id=? AND step_seq=?`，影响 0 行再 `INSERT`（兼容 MySQL 与 H2 的通用 Upsert 写法）。

---

### 3.3 表 3：`agent_step_log`（确定性步骤与 Replay 缓存表，L52–L74）

```sql
CREATE TABLE IF NOT EXISTS agent_step_log (
    id                BIGINT       NOT NULL AUTO_INCREMENT,
    run_id            VARCHAR(64)  NOT NULL,
    step_seq          INT          NOT NULL,
    sub_key           VARCHAR(128) NOT NULL DEFAULT 'main', -- ① ★ 并行子分支寻址键！
    epoch             BIGINT       NOT NULL,
    step_type         VARCHAR(32)  NOT NULL,                -- ② LLM_CALL / TOOL_READ / TOOL_WRITE
    tool_name         VARCHAR(128)          DEFAULT NULL,
    idempotency_key   VARCHAR(128) NOT NULL,                -- ③ ★ 64 位 Canonical SHA-256
    exec_status       VARCHAR(32)  NOT NULL,                -- ④ ★ DISPATCHING -> SUCCEEDED / FAILED（两阶段核心！）
    request_digest    TEXT                  DEFAULT NULL,
    result_ref        MEDIUMTEXT            DEFAULT NULL,   -- ⑤ ★ Replay 复用缓存：直接存工具结果或序列化后的 CachedLlmTurn！
    prompt_tokens     INT          NOT NULL DEFAULT 0,      -- ⑥ 计费真相源：崩溃恢复用来反算 Redis 预算！
    completion_tokens INT          NOT NULL DEFAULT 0,
    latency_ms        BIGINT       NOT NULL DEFAULT 0,
    error_message     VARCHAR(512)          DEFAULT NULL,
    created_at        TIMESTAMP(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3),
    updated_at        TIMESTAMP(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3),
    PRIMARY KEY (id),
    CONSTRAINT uk_step_run_step_sub UNIQUE (run_id, step_seq, sub_key), -- ★ 三列联合唯一键！
    CONSTRAINT uk_step_idem_key     UNIQUE (idempotency_key),           -- ★ 全局幂等唯一约束！
    KEY idx_step_run_status (run_id, exec_status)
);
```
> **重点体会 `uk_step_run_step_sub (run_id, step_seq, sub_key)`**：
> 为什么不能只建 `(run_id, step_seq)`？因为 `step_seq = 1` 时阶段一并发跑了两路 MCP 工具：
> - 分支 1：`(run-001, 1, "workflow:query_service_metrics")`
> - 分支 2：`(run-001, 1, "workflow:query_recent_error_logs")`
> 到了 `step_seq = 2`（Turn 0）：
> - 大模型推理：`(run-001, 2, "llm")`
> - 本轮调工具：`(run-001, 2, "call_redis_1")`
> 有了第三列 `sub_key`，同一 `step_seq` 下的并行分支与 LLM/工具步骤全部互不冲突、精准寻址！

---

### 3.4 表 4：`agent_approval`（人工审批表，L77–L98）

```sql
CREATE TABLE IF NOT EXISTS agent_approval (
    approval_id        VARCHAR(64)  NOT NULL,
    run_id             VARCHAR(64)  NOT NULL,
    step_seq           INT          NOT NULL,
    sub_key            VARCHAR(128) NOT NULL,
    risk_level         VARCHAR(32)  NOT NULL,               -- L2_HIGH_WRITE
    proposed_tool      VARCHAR(128) NOT NULL,               -- rollback_service_release
    proposed_args_json TEXT         NOT NULL,               -- 待审批的完整业务参数 JSON
    idempotency_key    VARCHAR(128) NOT NULL,               -- ★ 与 Write-Ahead 共用同一个 64 位确定性幂等键！
    reason             TEXT         NOT NULL,               -- ★ 真机 DeepSeek 踩坑升级：原 VARCHAR(512) 被 572 字理由打爆，改为 TEXT！
    decision           VARCHAR(32)  NOT NULL DEFAULT 'PENDING', -- PENDING / APPROVED / REJECTED / EXPIRED
    approver           VARCHAR(64)           DEFAULT NULL,
    comment            VARCHAR(512)          DEFAULT NULL,
    expire_at          TIMESTAMP(3) NOT NULL,               -- 超时未审自动 EXPIRED + CANCELLED
    decided_at         TIMESTAMP(3)          DEFAULT NULL,
    created_at         TIMESTAMP(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3),
    PRIMARY KEY (approval_id),
    CONSTRAINT uk_approval_idem UNIQUE (idempotency_key),   -- 防崩溃重跑重复插入两张审批单！
    KEY idx_approval_run_decision    (run_id, decision),
    KEY idx_approval_decision_expire (decision, expire_at)  -- 专供 Reconciler 扫超时 PENDING 审批单！
);
```

---

## 四、沙盘推演：一次正常诊断跑完后，4 张表里真实躺着哪几行数据？

以 `run-a1b2c3d4e5f6`（Redis 热点故障诊断完成）为例：
- **`agent_run`（1 行）**：`run_id=run-a1b2c3d4e5f6, status=COMPLETED, epoch=2, lease_owner=NULL, lease_expire_at=NULL, tokens_used=918`
- **`agent_checkpoint`（3 行）**：`step_seq=1 (TRIAGING)`、`step_seq=2 (INVESTIGATING)`、`step_seq=3 (COMPLETED)`
- **`agent_step_log`（5 行）**：
  1. `(step=1, sub="workflow:query_service_metrics", type=TOOL_READ, status=SUCCEEDED)`
  2. `(step=1, sub="workflow:query_recent_error_logs", type=TOOL_READ, status=SUCCEEDED)`
  3. `(step=2, sub="llm", type=LLM_CALL, status=SUCCEEDED, prompt=310, completion=32)`
  4. `(step=2, sub="call_redis_1", type=TOOL_READ, status=SUCCEEDED)`
  5. `(step=3, sub="llm", type=LLM_CALL, status=SUCCEEDED, prompt=480, completion=96)`
- **`agent_approval`（0 行）**：纯只读排障未触发高危变更。

---

## 五、小白看源码必卡 5 问（FAQ）

1. **Q：为什么仓库里没用 MyBatis-Plus 写 Mapper XML，而是用了 Spring Framework 6.1 新增的 `JdbcClient`？**  
   **A**：我们在父 POM 中兼容保留了 MyBatis-Plus 版本定义，但持久化内核的 4 张核心表大量是**强条件原子 CAS SQL**（如带 4 个 `WHERE` 条件的 `tryClaimLease` 和 `CASE WHEN :clearLease THEN NULL`），用 Spring 原生 `JdbcClient` 配合 JDK 21 文本块（`"""..."""`）可以直接在 Java 里直观看到 100% 完整的原生 SQL 和绑定参数，零 ORM 缓存黑盒，性能与可读性拉满！

2. **Q：为什么时间字段全部用 `TIMESTAMP(3)` 而不是 `DATETIME` 或 `TIMESTAMP`？**  
   **A**：`(3)` 表示**精确到毫秒（3 位小数秒）**！默认 `TIMESTAMP` 只精确到秒——而在高并发测试或审批唤醒后 50ms 内抢占租约时，秒级精度会导致大量时间戳相等误判；毫秒精度 `TIMESTAMP(3)` 与 Java 的 `Instant` / `System.currentTimeMillis()` 完美对齐。

3. **Q：测试环境为什么不需要先手动起 MySQL 就能跑通 `mvn test`？**  
   **A**：因为 `aegis-runtime/src/test/resources/application-test.yml` 配置了 **H2 内存数据库的 MySQL 兼容模式（`MODE=MySQL`）**，并且 `V1__init_schema.sql` 专门兼容了 MySQL 8.0 与 H2 双端语法！启动正式服务时走 `application.yml` 连真实 MySQL 8（端口 3307）。

4. **Q：`agent_run.tokens_used` 已经有总 Token 数了，为什么 `agent_step_log` 还要存每一行的 `prompt_tokens` 和 `completion_tokens`？**  
   **A**：`agent_step_log` 才是细粒度计费的**原子真相源**！因为中途某个 LLM 轮次完成后、`agent_run` 还没更新 `tokens_used` 时可能崩溃；通过汇总 `agent_step_log` 里每条 `SUCCEEDED` 记录，才能精准反算出真实消耗用于恢复对账和审计账单。

5. **Q：为什么 `agent_run.result_json` 用 `MEDIUMTEXT`（16MB），而 `request_json` 用 `TEXT`（64KB）？**  
   **A**：告警入参 `IncidentRequest` 通常只有几百字节到几 KB，`TEXT` 绰绰有余；而 `DiagnosisReport` 内嵌了完整的 `steps` 轨迹列表（包含多轮工具返回摘要），可能超过 64KB，用 `MEDIUMTEXT` 防截断。

---

## 六、IDEA 实操与面试升华

### 动手实操
打开 `aegis-runtime/src/main/resources/db/migration/V1__init_schema.sql`，逐行对照上面 4 张表，并在 `AgentRunRepository.java:275`（`findExpiredActiveRuns`）验证其 `WHERE` 列顺序与 `KEY idx_agent_run_status_lease (status, lease_expire_at)` 完全一一对应。

### ⚠️ 当前短板
- 单库单表架构，日均千万级任务规模下 `agent_step_log` 增长极快，需要冷热分离归档与按 `run_id` 分库分表。

### 📌 生产延伸
- 超过 7 天的终态 `agent_step_log` 与 `agent_checkpoint` 定时迁移至 ClickHouse / OSS 归档，保持线上 InnoDB 热表体积小、高频巡检索引常驻 Buffer Pool。

### 💬 一句话面试话术
> **“AegisOps 用 MySQL 4 张正交表构建了持久化执行引擎：`agent_run` 管状态机、租约与 `epoch` Fencing Token，`agent_step_log` 用 `(run_id, step_seq, sub_key)` 三列唯一键支撑并行分支增量 Replay 与 Write-Ahead 两阶段幂等，`agent_approval` 管人工审批挂起；全链路严格遵循‘事务内零网络 I/O’短事务铁律，并通过 `(status, lease_expire_at)` 等复合索引保证定时自愈巡检零全表扫描。”**
