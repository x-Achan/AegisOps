# 07B - Redis ZSet 精确延迟重试调度器与 Full Jitter 防惊群

> **所属卷**：第三卷 · MySQL 持久化内核、Redis 高阶治理与异步安全底座  
> **阅读难度**：★★☆☆☆（彻底打通“429/TPM 限流泊车 → ZSet 精确延迟唤醒 → MySQL 真相源兜底”闭环）  
> **前置阅读**：[07A-Kafka-ClaimAndHandOff异步调度与Trace旁路源码拆解.md](./07A-Kafka-ClaimAndHandOff异步调度与Trace旁路源码拆解.md)

---

## 本课源码定位导航表

| 涉及文件（相对仓库根目录） | 核心文件 / 类 | 关键方法 / 脚本 | 起止行号 |
| :--- | :--- | :--- | :---: |
| `aegis-runtime/src/main/resources/lua/delay_queue_pop.lua` | 延迟队列原子弹出脚本 | `ZRANGEBYSCORE` + `ZREM` 原子弹出 | L1–L11 |
| `aegis-runtime/src/main/java/com/aegisops/runtime/async/PreciseDelayScheduler.java` | 精确延迟重试调度器 | `computeExponentialBackoffWithJitterMs()` / `scheduleDelayedDispatch()` / `pollAndDispatchDue()` | L1–L101 |
| `aegis-runtime/src/main/java/com/aegisops/runtime/engine/HybridAgentEngine.java` | 429/TPM 泊车触发点 | `catch (RetryableRateLimitException)` + `epoch >= 12` 毒丸熔断 | L294–L312 |
| `aegis-runtime/src/main/java/com/aegisops/runtime/persistence/AgentRunRepository.java` | 泊车落库与到期兜底查询 | `parkForDelayedRetryFenced()` / `findDueDelayedRuns()` | L121–L160 |

---

## 一、零基础通识课：为什么不用 `Thread.sleep`、也不用 Kafka 多级延迟 Topic 做重试？

当大模型厂商返回 `HTTP 429 Too Many Requests` 或本地 Redis 触发 `TPM_EXCEEDED`（还剩 17.3 秒才到下一分钟桶）时，怎么让这个任务在 **17.3 秒后精准复活续跑**？

对比三种常见方案：

| 方案 | 做法 | 生产致命缺陷 |
| :--- | :--- | :--- |
| **❌ V1：`Thread.sleep(17300)`** | 就在当前线程里原地死睡等 17 秒 | ① 白占租约和并发舱壁许可；② 睡到一半机器重启任务直接丢；③ 100 个任务一起睡把所有工作线程全堵死！ |
| **⚠️ V2：Kafka 固定阶梯延迟 Topic** | 硬建 `delay-5s` / `delay-15s` / `delay-60s` 多个 Topic | ① 运维一堆 Topic 复杂且粒度极粗（只能选 15s 或 60s）；② **惊群效应（Thundering Herd）**：50 个同时被限流的任务全进 `delay-15s`，15 秒后齐刷刷同一毫秒复活再撞一遍 429！ |
| **✅ V3：AegisOps Redis ZSet + Lua + Full Jitter + MySQL 双保险** | 释放租约泊车 → 按 `score = triggerEpochMs` 写入 Redis ZSet → 定时 Lua 原子弹出重投 Kafka → MySQL `next_trigger_at` 兜底 | **任意毫秒级精准调度 + 随机打散绝不惊群 + 释放租约零内存占用 + 即使 Redis 重启 MySQL 照样 5 秒兜底捞回！** |

### 什么是 Redis ZSet（有序集合）？为什么天生适合延迟队列？
Redis 的 **ZSet（Sorted Set）**底层是 **哈希表 + 跳跃表（SkipList）**：每个成员（`member = runId`）都关联一个 `double` 分数（`score = 目标唤醒的毫秒时间戳 triggerEpochMs`），跳跃表永远按 `score` 从小到大排好队！
- 添加一个延迟任务：`ZADD aegis:delay:dispatch 1735200017300 run-a1b2c3d4e5f6` —— 时间复杂度 $O(\log N)$；
- 查此刻（`nowMs`）所有已经到期的任务：`ZRANGEBYSCORE aegis:delay:dispatch -inf <nowMs> LIMIT 0 50` —— 直接从跳跃表最头部顺序摘出前 50 个，微秒级完成！

---

## 二、完整源码逐行精读

### 2.1 多节点防重复捞单的原子弹出脚本：`delay_queue_pop.lua`（L1–L11）

```lua
-- KEYS[1] = aegis:delay:dispatch     （ZSet 延迟队列键）
-- ARGV[1] = nowEpochMs               （当前服务器毫秒时间戳）
-- ARGV[2] = batchLimit               （单次最多弹出条数，默认 50，防单批过大卡住主线程）

-- ① 从负无穷 (-inf) 到当前时间 (nowEpochMs)，取出最先到期的最多 50 个 runId
local due = redis.call('ZRANGEBYSCORE', KEYS[1], '-inf', ARGV[1], 'LIMIT', 0, tonumber(ARGV[2]))
if #due > 0 then
    -- ② ★ 必须在同一个 Lua 脚本内立刻 ZREM 移除！
    --    思考：如果不写 Lua，拆成 Java 里先 rangeByScore 再 remove 会怎样？
    --    集群有 3 台 Runtime 实例每秒都在扫这个 ZSet！3 台机器同时查出同一批 50 个 runId，
    --    全都会往 Kafka 重复投递 3 遍！合进同一个 Lua 脚本后，Redis 单线程保证严格只有 1 台机器抢到并弹出！
    --    unpack(due) 是 Lua 语法，把数组展开成可变参数一次性传给 ZREM！
    redis.call('ZREM', KEYS[1], unpack(due))
end
return due
```

---

### 2.2 Full Jitter 指数退避与轮询重投：`PreciseDelayScheduler.java`（L50–L100）

```java
/**
 * ① ★ Full Jitter 随机抖动指数退避算法（参考 AWS Architecture Blog 最佳实践）：
 *    假设 baseMs = 1000ms (1秒), maxMs = 30000ms (30秒)：
 *    - attempt = 0 -> exp = 1s  -> 区间 [0.5s, 1.0s) 取随机，保底 1000ms
 *    - attempt = 1 -> exp = 2s  -> 区间 [1.0s, 2.0s) 均匀随机打散
 *    - attempt = 2 -> exp = 4s  -> 区间 [2.0s, 4.0s) 均匀随机打散
 *    - attempt = 3 -> exp = 8s  -> 区间 [4.0s, 8.0s) 均匀随机打散
 *    - attempt >= 5 -> cap 封顶 30s -> 区间 [15.0s, 30.0s) 均匀随机打散！
 *    效果：即使 50 个并发任务在同一毫秒撞到上游 429，它们的下次重试也会被均匀打散在十几秒的时间窗内，彻底消灭二次惊群！
 */
public long computeExponentialBackoffWithJitterMs(int attempt, long baseMs, long maxMs) {
    // Math.min(attempt, 10) 防位运算左移溢出变成负数！
    long exp = baseMs * (1L << Math.min(attempt, 10));
    long cap = Math.min(maxMs, exp);
    long jitter = ThreadLocalRandom.current().nextLong(0, Math.max(1L, cap / 2));
    return Math.max(baseMs, (cap / 2) + jitter);
}

// ② 注册延迟任务：把 runId 按目标唤醒毫秒时间戳写入 ZSet
public void scheduleDelayedDispatch(String runId, long delayMs) {
    long triggerEpochMs = Instant.now().toEpochMilli() + Math.max(0L, delayMs);
    if (!redisEnabled) return;
    // ZSet 天然幂等去重：同一个 runId 如果被重复 add，只会覆盖更新 score 而不会存两份！
    redisTemplate.opsForZSet().add(DELAY_ZSET_KEY, runId, triggerEpochMs);
    log.info("[DelayScheduler] Scheduled run={} after {} ms (triggerAt={})", runId, delayMs, triggerEpochMs);
}

// ③ 每 1 秒定时拉取到期任务并重新投递回 Kafka 主派发 Topic
@Scheduled(fixedDelayString = "${aegis.runtime.delay-poll-interval-ms:1000}")
public void scheduledPoll() {
    if (!redisEnabled) return;
    pollAndDispatchDue(50);
}

public List<String> pollAndDispatchDue(int batchLimit) {
    if (!redisEnabled) return List.of();
    long nowMs = Instant.now().toEpochMilli();
    List<?> raw = redisTemplate.execute(
            popDueScript, List.of(DELAY_ZSET_KEY), String.valueOf(nowMs), String.valueOf(batchLimit)
    );
    if (raw == null || raw.isEmpty()) return List.of();

    List<String> popped = new ArrayList<>(raw.size());
    for (Object item : raw) {
        String runId = String.valueOf(item);
        popped.add(runId);
        // 查回原告警指纹作为 Kafka 分区 Key，重新投递进 agent.incident.dispatch 队列唤醒续跑！
        String key = runRepo.findById(runId).map(r -> r.incidentFingerprint()).orElse(runId);
        dispatchProducer.dispatch(key, runId);
    }
    return popped;
}
```

---

## 三、全链路双保险沙盘推演：当 DeepSeek 突然返回 429 时发生了什么？

| 时刻 | 发生组件 | 精确动作与存储状态 |
| :---: | :--- | :--- |
| **t=0ms** | `HybridAgentEngine.java:505` | DeepSeek 返回 `429 Too Many Requests` → `catch` 立刻调 `tokenRateLimiter.reconcile(..., 0)` 全额退还预扣额度 → 算 Full Jitter 退避 `backoffMs = 1750ms` → 抛 `RetryableRateLimitException` |
| **t=2ms** | `HybridAgentEngine.java:294-312` | 检查 `epoch < 12`（未触碰毒丸上限）→ 调 `runRepo.parkForDelayedRetryFenced` 把 MySQL 中 `lease_owner=NULL, lease_expire_at=NULL, next_trigger_at=t+1750ms` → 调 `delayScheduler.scheduleDelayedDispatch(runId, 1750)` 写入 Redis ZSet → 推 SSE `RATE_LIMITED_RETRY_SCHEDULED` → **方法返回，释放虚拟线程与所有内存！** |
| **t=1750ms** | `PreciseDelayScheduler.java:83` | `delay_queue_pop.lua` 原子弹出 `runId` → `dispatchProducer.dispatch(fp, runId)` 重投 Kafka |
| **t=1755ms** | `IncidentDispatchConsumer` → `HybridAgentEngine` | 虚拟线程唤醒 → `tryClaimLease` 抢占成功（`epoch` 递增 +1）→ 阶段一与历史已完成轮次全部 0 耗费 Replay 跳过 → 从被 429 中断的那一轮无缝续跑成功！ |
| **异常兜底** | *(假设 t=1000ms 时 Redis 突然宕机重启丢了 ZSet)* | t=5000ms 时 `DurableReconciler.recoverDueDelayedRuns()` 扫描 MySQL `next_trigger_at <= now` 精准捞出该 `runId` 续跑——**绝不丢单！** |

---

## 四、小白看源码必卡 5 问（FAQ）

1. **Q：为什么 `HybridAgentEngine.java:296` 的毒丸熔断条件是 `if (epoch >= 12L)`，而不是专门在数据库里多加一列 `retry_count`？**  
   **A**：太巧妙了！因为每次重新唤醒抢占租约 `tryClaimLease` 都会把 `epoch` 原子 `+1`！正常流程从创建到完成 `epoch` 一般只有 `2 ~ 4`；如果因为上游永久 429（比如账号欠费）反复泊车重跑，`epoch` 会一路单调涨到 `12`，直接复用 `epoch` 就能在零额外表字段开销下精准切断毒丸死循环！

2. **Q：`delay_queue_pop.lua` 里用 `unpack(due)`，如果 `batchLimit` 传得很大（比如 10,000）会出什么问题？**  
   **A**：Lua 5.1（Redis 内嵌引擎）的 `unpack()` 展开参数有栈上限（通常约 7999 个元素），传太大会报 `too many results to unpack`！所以我们严格限制单批 `batchLimit = 50`，既远低于栈上限，又绝不阻塞 Redis 单线程主循环！

3. **Q：如果 `PreciseDelayScheduler.pollAndDispatchDue` 刚把 `runId` 从 ZSet 弹出，还没来得及发给 Kafka 本节点就 `kill -9` 了，任务会丢吗？**  
   **A**：不会！因为刚才泊车时我们在 MySQL `agent_run.next_trigger_at` 同步写了一份持久化到期时间；最多 5 秒后 `DurableReconciler.recoverDueDelayedRuns()` 会扫到它并重新拉起！

4. **Q：当 `aegis.kafka.enabled=false`（单机演示未启 Kafka）时，泊车任务还能被唤醒吗？**  
   **A**：能！此时 `PreciseDelayScheduler` 里的 `dispatchProducer.dispatch()` 返回 `false`，但 5 秒内 `DurableReconciler.recoverDueDelayedRuns()` 扫到 MySQL `next_trigger_at <= now`，其 `dispatchOrResume()` 看到 Kafka 未开就会自动降级提交给本机 `ioVirtualExecutor` 虚拟线程唤醒续跑！

5. **Q：为什么 `ThreadLocalRandom.current()` 比 `new Random()` 更好？**  
   **A**：多线程高并发下共用一个 `java.util.Random` 实例会在内部 `AtomicLong seed` 上激烈 CAS 自旋争抢；`ThreadLocalRandom.current()` 为每条线程维护独立随机数种子，零竞争性能极高！

---

## 五、IDEA 逐行 Debug 作业 + 面试升华

### 动手 Debug 实操
打开 `KafkaClaimAndHandOffIntegrationTest.java`，找到延迟重试测试方法，在 `PreciseDelayScheduler.java:63`（`ZADD`）和 L83（`delay_queue_pop.lua` 执行）打断点，观察 `runId` 被写入 ZSet 后，在到期前调 `pollAndDispatchDue` 返回空列表、到期后瞬间原子弹出并投递回 Kafka 消费完成！

### ⚠️ 当前短板
- Redis ZSet 轮询间隔默认 1 秒，唤醒精度在 `0 ~ 1000ms` 误差区间（对分钟级限流和秒级 429 退避完全足够，但非微秒级硬实时调度器）。

### 📌 生产延伸
- 若单机每秒轮询多实例产生空轮询流量，可对 `scheduledPoll()` 引入 Redis 短期抢锁或按分片 Key（`aegis:delay:dispatch:{0..7}`）把延迟队列拆成 8 槽分摊吞吐。

### 💬 一句话面试话术
> **“遇到大模型 429 或本地 TPM 限流，直接标 `FAILED` 会丢告警、原地 `sleep` 会占死线程、用 Kafka 多级延迟 Topic 又会产生整点复活惊群；我们采用优雅泊车 + Redis ZSet + Lua 原子弹出（`ZRANGEBYSCORE`+`ZREM` 防多节点重复捞单）+ Full Jitter 指数退避实现任意毫秒精准打散唤醒，同时以 MySQL `next_trigger_at` 作为 Redis 宕机时的真相源兜底，并用 `epoch >= 12` 毒丸上限杜绝上游永久 429 死循环。”**
