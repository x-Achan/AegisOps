# 10 - 项目上线前两轮源码级 Deep Review 与加固闭环记录

> 这份文档记录了 Phase 4 收官后我们对全部生产源码执行的**两轮逐行 P8 级 Code Review**，共识别并彻底修复了 **11 项真实工程隐患**（全部配有自动化回归测试），是非常硬核的面试“线上踩坑与架构演进”素材。

---

## 第一轮源码级 Review 修复清单（8 项）

| 级别 | 发现的真实源码漏洞 | 根因与生产后果 | 修复落地与回归验证 |
| :---: | :--- | :--- | :--- |
| **P0** | `tryClaimLease` 缺少租约过期校验 | Kafka 重复投递时 Worker B 会直接抢走仍在健康运行的 Worker A 的任务，引发无故脑裂报错 | SQL 强校验 `status NOT IN (...,'WAITING_APPROVAL') AND (lease_expire_at IS NULL OR lease_expire_at <= :now)`；`transitionFromWaitingApproval` 置 `lease_expire_at = NULL` 消除毫秒精度时钟竞态 |
| **P0** | 命中 TPM/RPM 或上游 429 直接判死 `FAILED` | 未接入 `PreciseDelayScheduler`，瞬时限流直接导致任务失败 | 区分不可重试 `RUN_BUDGET_EXCEEDED` 与可重试限流/429；命中后释放租约、落 `next_trigger_at`、投递延迟队列，并由 `DurableReconciler.recoverDueDelayedRuns` 兜底恢复 |
| **P0** | `AlertStormAggregator.releasePending` 非原子 `GET+DEL` | 两次 RTT 之间可能误删他人已转 `ACTIVE` 的聚合窗口 | 新增原子 Lua 脚本 `alert_storm_release.lua`；单测验证旧 Token 绝不误删他人活跃窗口 |
| **P1** | `WarmSandboxPool` 未接入主链路 | 处于孤岛状态，无法向面试官展示触发节点 | 新增 `SandboxLogOffloader` 接入 `HybridAgentEngine` 初筛大日志自动分流 + `SandboxController` 独立接口 |
| **P1** | Replay 命中前仍先调用 `tokenRateLimiter.reserve()` | 崩溃恢复 Replay 本不调 LLM，却可能被误限流 | 限流预扣与校准下沉至真正发起 `invokeLlmWithRateLimitAndBackpressure` 的回调内部，Replay 零限流损耗 |
| **P1** | 人工驳回与审批超时漏发 `RUN_CANCELLED` SSE/Trace | 前端 SSE 长连接挂死不关闭、审计账单漏记取消单 | `HumanApprovalService.reject` 与 `DurableReconciler.expireTimedOutApprovals` 补发 `RUN_CANCELLED` SSE 与 Trace |
| **P2** | `IncidentDispatchConsumer` 无界移交 & `Reconciler` 同步阻塞 | 万条 Kafka 突发消息冲垮 HikariCP；扫表单线程被慢恢复阻塞；Redis Budget 对账未接线 | 新增 `dispatchConcurrencySemaphore` 消费背压；`scheduledSweep` 异步派发；恢复前自动调用 `syncRunBudgetFromDb` 闭合 R3 |
| **P2** | 开箱 `sql.init.mode=never` & 控制台未同步靶场画像 | 首次连空 MySQL 缺表报错；前端切场景易与靶场状态错位 | 默认开启幂等 `sql.init.mode=always`；控制台增加 `/demo/switch-target/{profile}` 自动同步 |

---

## 第二轮修后复审修复清单（3 项深水区边界）

| 编号 | 修后复审揪出的隐蔽边界 | 修复方案 |
| :---: | :--- | :--- |
| **H9** | **永久 429 Poison-Pill 无限循环**：若外部 API Key 永久欠费一直 429，任务会无限泊车重试 | 基于单调 `epoch` 增设重试上限熔断（`epoch >= 12` 自动终结为 `FAILED: RATE_LIMIT_RETRIES_EXHAUSTED`） |
| **H10** | **审批落库崩溃窗口唯一键冲突**：插入 `agent_approval` 后、更新 `agent_run=WAITING_APPROVAL` 前崩溃，恢复重跑会撞 `uk_approval_idem` | 新增 `AgentApprovalRepository.findByIdempotencyKey` 幂等复用已有审批单 |
| **H11** | **Java 21 虚拟线程 `synchronized` 清零检查**：`DockerJavaContainerRuntime` 懒加载残留 1 处 `synchronized (this)` | 改为 `ReentrantLock`，实现全项目 `src/main` **0 处 `synchronized`** 关键字 |
