# 05 - Phase 2 测试与验证报告（Durable Execution 混沌与恢复实证）

## 1. 验证环境与复现命令

- **JDK**：Java 21.0.9 LTS
- **数据库**：生产/Docker 指向 MySQL 8.0；自动化测试使用 H2 (`MODE=MySQL`) 加载同一份 [V1__init_schema.sql](file:///D:/JavaProjects/AegisOps/aegis-runtime/src/main/resources/db/migration/V1__init_schema.sql)
- **一键复现命令**：
  ```powershell
  $env:JAVA_HOME="D:\work_software\Java\jdk-21"
  Set-Location "D:\JavaProjects\AegisOps"
  & "D:\work_software\JetBrains\IntelliJ IDEA Community Edition 2025.2.5\plugins\maven\lib\maven3\bin\mvn.cmd" test
  ```

---

## 2. 全量测试结果总览（15/15 PASS，总耗时 14.87s）

| 模块 | 测试类 | 用例数 | 通过 | 失败 | 耗时 |
| :--- | :--- | :---: | :---: | :---: | :---: |
| `aegis-common` | `IdempotencyKeyGeneratorTest` | 3 | 3 | 0 | 0.16s |
| `aegis-mock-llm` | `MockChatControllerTest` | 2 | 2 | 0 | 3.23s |
| `aegis-runtime` (Phase 1 回归) | `HybridAgentEngineIntegrationTest` | 5 | 5 | 0 | 1.20s |
| `aegis-runtime` (Phase 2 新增) | `DurableExecutionIntegrationTest` | 5 | 5 | 0 | ~8.4s |
| **合计** | **4 个测试类** | **15** | **15** | **0** | **14.87s** |

---

## 3. Phase 2 核心验证矩阵（`DurableExecutionIntegrationTest`）

| 测试用例 | 模拟的真实生产灾难 | 关键断言与实证结果 |
| :--- | :--- | :--- |
| `shouldRecoverFromMidFlightCrashWithoutDuplicateLlmCalls` | Agent 执行完 Turn 0（LLM + `query_redis_diagnostics`）后进程突然 `kill -9` 崩溃 | 租约过期后由 `DurableReconciler` 接管恢复：`epoch` 从 `2 -> 3`，状态流转 `COMPLETED`，**Mock LLM 真实总调用次数严格为 `2`（Turn 0 命中 Replay 跳过，零重复 Token 扣费）** |
| `shouldRejectStaleWorkerWriteWithFencingToken` | Worker A (`epoch=2`) 发生 Full GC 停顿，Worker B 抢占接管 (`epoch=3`) 后 Worker A 苏醒继续写库 | Worker A 用旧 `epoch=2` 调 `transitionStatusFenced` 与 `saveCheckpointFenced` **均抛出 `StaleEpochException` 被原子拒绝**；Worker B 用 `epoch=3` 正常推进 |
| `shouldCompleteHumanApprovalWakeUpAndIdempotentRollbackEndToEnd` | v2.4.2 发布异常导致 5xx 飙升，触发 L2 高危回滚审批全闭环 | 挂起态 `rollbackExecutionCount == 0` → SRE 审批后自动流转 `RESUMING -> EXECUTING_ACTION -> VERIFYING -> COMPLETED`，靶场版本回滚至 `v2.4.1` 且 `rollbackExecutionCount == 1` |
| `shouldPreventDoubleRollbackInWriteAheadCrashWindow` | **最凶险 R1 崩溃窗口**：下游 `rollback_service_release` 执行成功返回，但本地更新 `agent_step_log=SUCCEEDED` 前进程强杀 | Reconciler 接管后发现 `DISPATCHING` → 先调 `query_action_status(idempotencyKey)` 反查确认已回滚 → 直接收口进入 `VERIFYING -> COMPLETED`，**真实回滚次数严格为 `1`（零双回滚）** |
| `shouldCancelRunOnHumanRejectionAndApprovalTimeout` | 人工驳回高危变更 / 值班工程师超时未审批 | 人工驳回立即 `REJECTED + CANCELLED`；审批单超时由 `DurableReconciler` 扫表自动置 `EXPIRED + CANCELLED`，靶场回滚次数严格为 `0` |

---

## 4. Phase 2 联调踩坑记录

1. **MySQL 8.0 与 H2 的 `CREATE INDEX` 幂等差异**
   - **现象**：独立语句 `CREATE INDEX idx_...` 在同一测试 JVM 多个 Spring Context 初始化 H2 内存库时会报索引已存在（且 MySQL 8.0 不支持 `CREATE INDEX IF NOT EXISTS` 语法）。
   - **解法**：全部改为 `CREATE TABLE IF NOT EXISTS ... (..., KEY idx_... (...))` 表内索引声明，实现 MySQL 8.0 与 H2（MySQL 模式）双端 100% 幂等兼容。
2. **多容器测试类路径下 `DataSourceAutoConfiguration` 串扰**
   - **现象**：`aegis-runtime` 引入 `spring-boot-starter-jdbc` 后，测试中同 JVM 启动的辅助服务 `MockLlmApplication` / `McpTargetApplication` 也会触发自动数据源装配。
   - **解法**：在嵌入式辅助测试服务启动参数中显式排除 `DataSourceAutoConfiguration`，保持纯 Web 服务隔离。
