# 09 - 简历 STAR 终版写法与大厂面试通关手册

> 本文档中的**每一项数字**均来自你本机实测跑通的 [08-Phase4-压测与Eval量化报告.md](08-Phase4-压测与Eval量化报告.md)，可直接复制进简历，并在面试中底气十足地讲清复现脚本与源码细节。

---

## 一、双版本简历 STAR 写法（根据目标岗位按需切换）

### 版本 A：主投 AI Agent / AI 应用后端开发岗

**AegisOps · 生产级持久化 AI Agent 运行时与线上故障自愈平台（个人项目 · 开源可复现）**
`Java 21 · Spring Boot 3.4 · Spring AI 1.1 · Streamable HTTP MCP · MySQL 8 · Redis 8 · Kafka · Docker Sandbox`

* **架构定位与混合编排**：针对生产级 Agent 长耗时易中断、幻觉写操作风险与大日志上下文爆炸痛点，采用「Spring AI + Streamable HTTP MCP 标准化接入、自研 Durable Runtime 内核」分层架构，显式关闭框架内部自动工具循环（`internalToolExecutionEnabled=false`）收回 100% 控制权；以《知光社区》微服务为故障靶场，落地「确定性初筛 Workflow + 探索式 ReAct Agent + 高危审批挂起」混合编排。
* **持久化执行与安全护轨**：基于 MySQL 4 表与单调递增 `epoch`（Fencing Token）自研 Checkpoint 持久化状态机与租约续期，杜绝 Worker Full GC 脑裂写脏；基于确定性 `(step_seq, sub_key)` 寻址与 Canonical JSON 幂等键实现两阶段 Write-Ahead Intent 与崩溃窗口下游状态反查；设计 Docker 零宿主机挂载预热沙箱池（内存 TAR `putArchive` + `64MB tmpfs` + `--network=none` 用完即毁）与代码级 `PolicyGuard`，10 轮混沌强杀恢复率 **100%**（重复 LLM 扣费 **0**、双回滚 **0**），64 条靶场故障与 Prompt 注入 Eval 测试集通过率 **100%**（未授权高危写操作 **0**）。
* **高并发异步治理与跨实例 SSE**：利用 JDK 21 虚拟线程 + 信号量背压与 `CompletableFuture` 并行扇出超时降级，200 并发高 I/O 吞吐提升 **12.86×**（98.4 → 1265.8 req/s），5 路含慢故障工具初筛 P95 耗时降低 **83.1%**（1572 → 265ms）；基于 Redis Lua 实现两阶段告警风暴聚合（200 并发风暴拦截 **99.5%** 无效触发）与 TPM/RPM 双阶段预扣校准（100 并发超发误差 **0%**）；基于 Redis Streams + 单共享 Pub/Sub 实现跨实例非阻塞 SSE `Last-Event-ID` 断点续传（丢事件率 **0%**）；通过 Kafka Claim & Hand-off 模式消除长任务 Rebalance 风险并实现异步 Trace 观测管道。

---

### 版本 B：主投传统 Java 后端 / 基础架构 / 平台研发岗

**AegisOps · 分布式持久化长任务编排引擎与高并发治理平台（AI 故障排查场景）**
`Java 21 · Spring Boot 3.4 · JUC / Virtual Threads · MySQL 8 · Redis 8 (Lua/Streams/ZSet) · Kafka · Docker`

* **分布式一致性与防脑裂状态机**：针对分钟级长任务节点宕机丢状态、GC 停顿双写脑裂及外部写操作重放风险，基于 MySQL `JdbcClient` + `TransactionTemplate` 实现微事务持久化状态机；采用 `epoch` Fencing Token 原子 CAS 校验拦截过期租约写入，采用 Write-Ahead Intent（`DISPATCHING -> SUCCEEDED`）+ Canonical SHA-256 幂等键与下游状态反查封堵崩溃双写窗口，10 轮混沌 `kill -9` 恢复率 **100%**，零重复副作用。
* **高并发线程模型与背压治理**：对比实测传统固定平台线程池与 JDK 21 虚拟线程 + `Semaphore` 并发舱壁，200 并发 I/O 吞吐提升 **12.86×**；使用 `CompletableFuture` 并行扇出 + 单工具超时部分失败降级，将含慢依赖的 5 路采集 P95 延迟从 **1572ms 降至 265ms（-83.1%）**；严禁事务内执行网络 I/O 保护 HikariCP 连接池。
* **Redis & Kafka 深度工程实践**：编写 5 组原子 Lua 脚本落地两阶段告警风暴聚合（200 并发去重 **99.5%**）、TPM/RPM 双阶段预扣与幂等多退少补（100 并发零超发）及 ZSet 精确延迟重试；设计「Redis Streams 持久化 + 单共享 Pub/Sub 唤醒 + 非阻塞 `XRANGE`」跨实例 SSE 断线续传方案（规避 Lettuce 阻塞连接池耗尽，丢失率 **0%**）；基于 Kafka 手动 ack 的 Claim & Hand-off 移交模式彻底杜绝长耗时任务触发 Consumer Group Rebalance。

---

## 二、大厂 P7/P8 终面高频 10 连问速查卡

1. **Q：你的《知光社区》和《AegisOps》两个项目是什么关系？**
   - **A**：能力完全互补。知光社区证明高并发短链路 C 端读写一致性（毫秒级、BitMap/Canal/OutBox/缓存对账）；AegisOps 证明长链路、有状态、高 I/O 阻塞、强不确定性的生产级 AI Agent 工程能力，并且直接把知光社区作为真实故障靶场通过 MCP 接入。
2. **Q：为什么不用 Spring AI 默认的自动工具调用，而要显式设 `internalToolExecutionEnabled(false)`？**
   - **A**：框架默认自动循环是黑盒，会直接绕过我的每步 Checkpoint 落盘、死循环检测、L2 高危写操作人工审批挂起以及 Write-Ahead 幂等键注入。关闭内部循环后，Spring AI 只负责协议适配，状态机控制权 100% 在自研 Runtime 手里。
3. **Q：有了分布式锁，为什么还要做 MySQL `epoch` Fencing Token？**
   - **A**：分布式锁防不住 Worker A 发生 Full GC 停顿导致锁过期、Worker B 接管后 Worker A 苏醒继续写库的脑裂问题。把单调递增的 `epoch` 带入每次存储层 CAS 条件更新，才能在真相源彻底拒绝旧 Worker 写入。
4. **Q：调用完外部回滚 API 后、更新数据库前进程 `kill -9` 了怎么办？**
   - **A**：两阶段 Write-Ahead Intent。调下游前先写 `DISPATCHING` 和确定性 `idempotency_key`；恢复发现 `DISPATCHING` 时不盲目重试，先调 `query_action_status(idempotencyKey)` 反查下游，确认已回滚则直接标记 `SUCCEEDED` 收口，实测 5 次 R1 崩溃窗口零双回滚。
5. **Q：为什么并行工具调用不用自增序号，而要用 `(step_seq, sub_key)`？**
   - **A**：并行 `CompletableFuture` 完成顺序随机，自增序号会导致崩溃恢复 Replay 错位。扇出前主线程预分配确定性 `sub_key`（如 `workflow:query_service_metrics` 或 `tool_call_id`），崩溃后可做到子分支级增量断点续传。
6. **Q：Kafka 消费长耗时 Agent 任务怎么避免 Rebalance？立刻 ack 后进程挂了丢消息怎么办？**
   - **A**：采用 Claim & Hand-off 模式，Kafka 专用平台线程毫秒级移交虚拟线程执行并立刻 ack，彻底规避 `max.poll.interval.ms` 超时和队头阻塞；移交后宕机由 MySQL `lease_expire_at` + `DurableReconciler` 扫表递增 `epoch` 重投兜底，At-Least-Once 下沉到持久化真相源。
7. **Q：为什么跨实例 SSE 不用每连接一个 Redis Streams `XREAD BLOCK`？**
   - **A**：Spring Data Redis 底层 Lettuce 默认共享单连接，每前端连接一个 `XREAD BLOCK` 会瞬间打死连接或互相阻塞。我们用 Redis Stream 存持久化历史、全网关节点共享 1 条 Pub/Sub 唤醒连接，收到唤醒后非阻塞 `XRANGE` 增量拉取并单调去重，兼顾零丢事件和高并发。
8. **Q：大模型流式请求前不知道消耗多少 Token，TPM 限流怎么做的？**
   - **A**：Redis Lua 两阶段预扣-校准。发请求前按预估 Token 预扣 RPM/TPM/单任务 Budget 并写短 TTL 存根；拿到真实 `usage` 后 Lua 删除存根（保证校准幂等防双退）并按差值多退少补；单任务 Budget 还能按 MySQL `agent_step_log` 定期对账防崩溃泄漏。
9. **Q：恶意用户在日志里写 Prompt 注入指令诱导回滚，怎么防？**
   - **A**：纵深防御，绝不单靠 Prompt 软约束。第一层用 `<untrusted_log_data>` 做数据/指令隔离；第二层做 Schema 强校验与死循环签名熔断；第三层（最硬的防线）是独立于 LLM 的代码级 `PolicyGuard`，任何 `L2_HIGH_WRITE` 工具及未登记未知工具无条件拦截挂起等待人工审批。
10. **Q：Docker 沙箱为什么用内存 TAR `putArchive` + `tmpfs`，且用完即毁？**
    - **A**：零宿主机目录 Bind Mount 彻底避开 Windows WSL2 路径兼容与宿主机文件系统逃逸风险；`ArrayBlockingQueue` 预热池解决冷启动延迟，执行完在 `finally` 强制删除容器再由有界平台线程池异步补池，确保零跨任务污染。
