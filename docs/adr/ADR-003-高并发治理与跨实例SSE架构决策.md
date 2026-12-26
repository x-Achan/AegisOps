# ADR-003：高并发治理、非阻塞 SSE 与零挂载沙箱架构决策

- **状态**：已采纳（Phase 3 基准）
- **决策者**：AegisOps 项目组

---

## 1. 跨实例 SSE 断线续传：为什么选「Redis Streams + 单共享 Pub/Sub」，而不是纯 Pub/Sub 或每连接 `XREAD BLOCK`？

| 方案 | 断线重连防丢 | 多连接资源开销 | 结论 |
| :--- | :---: | :---: | :--- |
| 仅 Redis Pub/Sub | ❌ 断网 1 秒即丢消息 | 极低 | 排除 |
| 每前端连接独占 `XREAD BLOCK` | ✅ 支持 `Last-Event-ID` | ❌ 耗尽 Lettuce 共享连接/连接池 | 排除（Review D2） |
| **Redis Streams 持久化 + 1 条共享 Pub/Sub 唤醒 + 非阻塞 `XRANGE` 增量拉取** | ✅ 精准按 `Last-Event-ID` 零丢补发 | ✅ 全网关仅 1 条监听连接 | **采纳** |

---

## 2. Kafka 长耗时 Agent 消费：为什么选「Claim & Hand-off 立即 ack + MySQL Lease 兜底」，而不是同步消费完再 ack？

- 同步消费 2~5 分钟会触发 Kafka `max.poll.interval.ms` 超时踢出消费者、引发整个 Consumer Group Rebalance 风暴及分区队头阻塞。
- 采用 **Claim & Hand-off** 后，Kafka 只承担**高吞吐削峰与快速唤醒**职责，毫秒级移交虚拟线程并提交 Offset；**At-Least-Once 持久化容错**下沉到 Phase 2 的 MySQL `lease_expire_at` + `DurableReconciler`，配合 `epoch` Fencing Token 与 `WriteAheadStepExecutor` 实现端到端 Exactly-Once 语义。

---

## 3. 延迟重试：为什么选「Redis ZSet + Lua」而不是在 Kafka 硬建 5 个固定阶梯延迟 Topic？

- LLM 429 限流退避需要**任意毫秒的指数退避 + Full Jitter（防惊群）**，固定阶梯 Topic（如 5s/30s/5m）粒度僵硬且运维代码臃肿；
- Redis ZSet 按 `score = triggerEpochMs` 排序配合 `delay_queue_pop.lua` 原子弹出再投递回 Kafka，实现极简且精度达到秒/亚秒级（并与 MySQL `next_trigger_at` 形成持久化对账闭环）。

---

## 4. Docker 沙箱文件传入与生命周期：为什么用「内存 TAR `putArchive` + `tmpfs`」与「预热池用完即毁」？

- **零宿主机 Bind Mount**：在 Windows WSL2 与 Linux 混合开发部署下，宿主机路径挂载存在路径转义与跨文件系统性能坑，且扩大宿主机目录暴露面；改为内存 TAR 流写入容器 `64MB tmpfs` 彻底消除跨平台差异与宿主机逃逸面。
- **用完即毁（One-Shot Destroy）**：相比长期复用容器，每次执行完强制 `removeContainer(force=true)` 并由有界平台线程池异步补池，既享受预热池低冷启动延迟，又确保恶意脚本无法残留污染下一个租户任务。
