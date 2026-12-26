# 07 - Phase 3 测试与验证报告（真实 Redis 8 + 嵌入式 Kafka + 沙箱预热池）

## 1. 全量验证总览（22/22 PASS，总耗时 28.17s）

```powershell
$env:JAVA_HOME="D:\work_software\Java\jdk-21"
Set-Location "D:\JavaProjects\AegisOps"
& "D:\work_software\JetBrains\IntelliJ IDEA Community Edition 2025.2.5\plugins\maven\lib\maven3\bin\mvn.cmd" test
```

| 模块 | 测试类 | 用例数 | 通过 | 失败 | 验证基础设施 |
| :--- | :--- | :---: | :---: | :---: | :--- |
| `aegis-common` | `IdempotencyKeyGeneratorTest` | 3 | 3 | 0 | 纯 Java 21 单测 |
| `aegis-mock-llm` | `MockChatControllerTest` | 2 | 2 | 0 | Spring MockMvc |
| `aegis-runtime` (Phase 1) | `HybridAgentEngineIntegrationTest` | 5 | 5 | 0 | 真实 Mock LLM + Streamable HTTP MCP + H2(MySQL) |
| `aegis-runtime` (Phase 2) | `DurableExecutionIntegrationTest` | 5 | 5 | 0 | 真实崩溃注入 + Fencing Token + HITL 审批闭环 |
| `aegis-runtime` (Phase 3) | **`RedisGovernanceAndSseIntegrationTest`** | **4** | **4** | **0** | **真实独立进程 Redis 8.10.2（动态隔离端口）** |
| `aegis-runtime` (Phase 3) | **`KafkaClaimAndHandOffIntegrationTest`** | **1** | **1** | **0** | **真实 `@EmbeddedKafka` Apache Kafka Broker** |
| `aegis-runtime` (Phase 3) | **`WarmSandboxPoolTest`** | **2** | **2** | **0** | **真实内存 TAR 流 + 预热池用完即毁与补池** |
| **合计** | **7 个测试类** | **22** | **22** | **0** | **BUILD SUCCESS（28.17s）** |

---

## 2. Phase 3 新增 7 项核心测试用例明细

| 测试类 | 用例名称 | 核心实证断言 |
| :--- | :--- | :--- |
| `RedisGovernanceAndSseIntegrationTest` | `shouldAggregateConcurrentAlertStormAndSupportPendingRollback` | 20 线程瞬时并发告警 → 严格 **1 条 `NEW_PENDING`、19 条 `MERGED`**（计数 = 20）；`releasePending` 回滚后下条告警正常抢占不丢单 |
| `RedisGovernanceAndSseIntegrationTest` | `shouldEnforceTwoStageTpmRpmReserveAndIdempotentReconcile` | 预扣 800 → 申请 500 触发 `TPM_EXCEEDED`（`retryAfterMs > 0`）→ 按实际 350 退还 450 → 二次校准幂等返回 `false` 零双退 → 再次申请 500 放行 |
| `RedisGovernanceAndSseIntegrationTest` | `shouldReplayMissedSseEventsAfterLastEventIdWithoutLossOrDuplicate` | 发布 4 条 Stream 事件，携带 `Last-Event-ID = id2` 重连 → 非阻塞 `XRANGE` 精准补发 `[id3, id4]`，零丢事件、零重复 |
| `RedisGovernanceAndSseIntegrationTest` | `shouldAtomicallyPopDueDelayedTasksFromRedisZSet` | ZSet Lua 原子弹出到期 `run-due` 并投递派发器，未到期 `run-future` 保留；二次轮询零重复弹出 |
| `KafkaClaimAndHandOffIntegrationTest` | `shouldDispatchViaKafkaClaimAndHandOffAndCollectAsyncTrace` | `POST /ingest` → Kafka `agent.incident.dispatch` → Claim & Hand-off 立即 ack 移交虚拟线程 → DB 异步 `COMPLETED` → Kafka `agent.trace.events` 收到完整 Trace |
| `WarmSandboxPoolTest` | `shouldEnforceHardenedSecurityDefaultsAndZeroHostBindMountTar` | 验证零信任硬隔离参数全部开启 + `TarArchiveBuilder` 内存 TAR 正确包含 `analyze.py` 与 `input.log` |
| `WarmSandboxPoolTest` | `shouldUseWarmPoolDestroyAfterEachRunAndReplenishAsync` | 预热 2 容器 → 借用执行后立即强毁（`destroyedCount == 1`）→ 异步补池恢复容量 2 → 第二次执行分配全新容器（零跨任务污染） |

---

## 3. Phase 3 联调踩坑记录

1. **`commons-compress` 与 `docker-java` 的 `commons-io` 传递依赖冲突**
   - **现象**：运行 `TarArchiveBuilder` 时抛出 `NoSuchMethodError: FileTimes.toUnixTime(FileTime)`。
   - **根因**：`docker-java-core:3.4.2` 传递引入了旧版 `commons-io`，覆盖了 `commons-compress:1.27.1` 所需的 `commons-io:2.18.0`。
   - **解法**：在 `aegis-runtime/pom.xml` 中显式声明 `commons-io:2.18.0` 对齐版本。
2. **Spring 多构造器 Bean 自动装配歧义**
   - **现象**：`WarmSandboxPool` 同时提供给 Spring 用的 3 参构造器和给单测用的 4 参构造器，启动报 `No default constructor found`。
   - **解法**：在 Spring 注入构造器上显式标注 `@Autowired`。
