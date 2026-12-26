# 06A - Redis Lua 零基础入门与两阶段告警风暴聚合全源码拆解

> **所属卷**：第三卷 · MySQL 持久化内核、Redis 高阶治理与异步安全底座  
> **阅读难度**：★★☆☆☆（零基础 3 分钟看懂 Redis Lua 语法，逐行拆解 3 个防丢单脚本）  
> **前置阅读**：[05D-人工审批同事务唤醒与DurableReconciler后台自愈引擎.md](./05D-人工审批同事务唤醒与DurableReconciler后台自愈引擎.md)

---

## 本课源码定位导航表

| 涉及文件（相对仓库根目录） | 核心文件 / 类 | 关键内容 | 起止行号 |
| :--- | :--- | :--- | :---: |
| `aegis-runtime/src/main/resources/lua/alert_storm_acquire.lua` | 阶段一抢占脚本 | 5s 短租约 `PENDING:{token}` + 合并计数 | L1–L19 |
| `aegis-runtime/src/main/resources/lua/alert_storm_confirm.lua` | 阶段二转正脚本 | 校验 token 后升级 60s `ACTIVE:{runId}` | L1–L15 |
| `aegis-runtime/src/main/resources/lua/alert_storm_release.lua` | 异常原子释放脚本 | DB 写失败原子校验 `GET==PENDING:{token}` 再 `DEL` | L1–L12 |
| `aegis-runtime/src/main/java/com/aegisops/runtime/governance/AlertStormAggregator.java` | Lua Java 封装层 | `tryAcquirePending()` / `confirmActive()` / `releasePending()` | L1–L120 |
| `aegis-runtime/src/main/java/com/aegisops/runtime/async/IncidentIngestService.java` | 异步告警接入编排 | `ingestAsync()` 两阶段 + 异常释放闭环 | L1–L70 |

---

## 一、零基础通识课：3 分钟看懂 Redis Lua 脚本的 5 条核心语法

很多 Java 同学一看到 `.lua` 文件就头皮发麻，其实 Redis Lua 极其简单，掌握下面 5 条规则就能读懂本项目的全部 6 个脚本：

1. **数组下标从 `1` 开始（不是 `0`！）**：Java 传入的 `KEYS` 和 `ARGV` 列表，在 Lua 里是 `KEYS[1]`、`KEYS[2]`、`ARGV[1]`、`ARGV[2]`；
2. **`KEYS` vs `ARGV` 严格分工**：所有 Redis 的 **Key 名称**必须放 `KEYS` 里（Redis Cluster 靠它算分片槽），普通业务参数（如 TTL 秒数、token 字符串）放 `ARGV` 里；
3. **调 Redis 命令用 `redis.call(...)`**：比如 `redis.call('GET', KEYS[1])`、`redis.call('SET', KEYS[1], val, 'EX', 5)`；
4. **字符串拼接用两点 `..`，数字转换用 `tonumber()`**：Lua 里 `ARGV` 传进来默认全是字符串，做加减或传 TTL 时必须 `tonumber(ARGV[2])`；如果 `GET` 不存在返回 `false`（在 `if not existing then` 里为真）；
5. **为什么天然原子？**：Redis 核心执行引擎是**单线程事件循环**。一个 Lua 脚本发到 Redis 后，在它跑完返回之前，Redis **绝对不会插队执行任何其他客户端的命令**！并且 Spring 的 `DefaultRedisScript` 会在首次执行时计算脚本 SHA-1 缓存到 Redis，后续直接发极轻量的 `EVALSHA`，省流量又极快！

---

## 二、架构演进推演：为什么必须做“两阶段 3 脚本”？

当知光社区的 Redis 热点键崩了，Prometheus + 业务监控 1 秒内会疯狂推送 **200 条一模一样的告警**（同指纹 `zhiguang-community:redis-hotspot`）。如果不聚合，系统会同时启动 200 个 Agent 跑 200 遍大模型，白烧 **200 倍 Token 费用**！

- **❌ V1 朴素单阶段去重**：`SET agg:window:fp 1 NX EX 60`
  - **怎么崩？**：第 1 条 P0 告警拿到 60 秒窗口后，去写 MySQL `agent_run` 时刚好数据库抖动报错了！结果这 60 秒里后续涌进来的 199 条同源 P0 告警全被 Redis 拦截丢弃——**线上大故障整整 1 分钟静默丢单！**
- **⚠️ V2 常见半成品坑**：先占 5s 短锁，DB 写失败后在 Java 里写：
  ```java
  // ⚠️ 致命非原子竞态（Deep Review P0-3 真实修掉的漏洞！）
  if (("PENDING:" + token).equals(redis.opsForValue().get(windowKey))) {
      // 假设就在这 1 毫秒间隔里，我的 5s 短锁刚好到期，另一个请求抢锁并写库成功升级成了 ACTIVE:run-new！
      redis.delete(windowKey); // 💥 惨剧：我把别人合法的 60 秒 ACTIVE 窗口给误删了！
  }
  ```
- **✅ V3 AegisOps 生产级两阶段 3 脚本闭环**：
  1. `acquire.lua`：首条告警只拿 **5 秒短租约** `PENDING:{token}`；
  2. MySQL `engine.createRun()` 落库成功 → `confirm.lua` 原子校验仍是自己的 `PENDING:{token}`，才升级为 **60 秒** `ACTIVE:{runId}`；
  3. MySQL 写失败 → `release.lua` 在 **Lua 内部原子校验 `GET == PENDING:{token}` 才删除**，绝不误删他人窗口！

---

## 三、完整源码逐行精读

### 3.1 脚本 1：`alert_storm_acquire.lua`（L1–L19）

```lua
-- KEYS[1] = aegis:agg:window:{fingerprint}  （窗口状态键）
-- KEYS[2] = aegis:agg:count:{fingerprint}   （窗口内被合并的告警总条数）
-- ARGV[1] = pendingToken                    （本次请求随机生成的 12 位令牌）
-- ARGV[2] = pendingTtlSeconds               （阶段一短租约，默认 5 秒）

local existing = redis.call('GET', KEYS[1])                   -- ① 先看当前指纹有没有活跃或占位窗口
if not existing then                                          -- ② 不存在 -> 我是窗口内的第 1 条“幸运告警”！
    redis.call('SET', KEYS[1], 'PENDING:' .. ARGV[1], 'EX', tonumber(ARGV[2]))
    redis.call('SET', KEYS[2], '1', 'EX', tonumber(ARGV[2]))  -- ③ 计数键初始化为 1，同步设 5 秒短 TTL
    return {1, 1, 'PENDING:' .. ARGV[1]}                      -- ④ 返回数组：{statusCode=1(新建), count=1, holder}
else                                                          -- ⑤ 窗口已存在（无论是 PENDING 还是 ACTIVE）
    local count = redis.call('INCR', KEYS[2])                 -- ⑥ 原子累加合并计数（记录“帮业务省掉了多少条冗余告警”）
    return {0, count, existing}                               -- ⑦ 返回数组：{statusCode=0(合并拦截), 新计数, 当前持有者}
end
```

### 3.2 脚本 2：`alert_storm_confirm.lua`（L1–L15）与脚本 3：`alert_storm_release.lua`（L1–L12）

```lua
-- 【alert_storm_confirm.lua】仅在 MySQL agent_run 落库成功后调用！
-- ARGV[1] = expectedPendingToken, ARGV[2] = runId, ARGV[3] = activeWindowTtlSeconds (默认 60 秒)
local cur = redis.call('GET', KEYS[1])
if cur == ('PENDING:' .. ARGV[1]) then                        -- ① ★ 核对令牌！防止我超时太久窗口已被别人接管
    redis.call('SET', KEYS[1], 'ACTIVE:' .. ARGV[2], 'EX', tonumber(ARGV[3])) -- ② 正式转正为 60s ACTIVE:{runId}！
    redis.call('EXPIRE', KEYS[2], tonumber(ARGV[3]))          -- ③ 计数键同步续期 60s，保持生命周期一致
    return 1
end
return 0
```

```lua
-- 【alert_storm_release.lua】仅在 MySQL agent_run 写失败的 catch 块调用！
-- ARGV[1] = expectedPendingToken
if redis.call('GET', KEYS[1]) == ('PENDING:' .. ARGV[1]) then -- ① ★ 与上面同理，GET 与 DEL 合成一条不可分割的原子指令！
    redis.call('DEL', KEYS[1], KEYS[2])                       -- ② 同步清理窗口键和计数键，立刻让下一条重试告警进来！
    return 1
end
return 0
```

### 3.3 Java 侧完整串联：`IncidentIngestService.java`（L39–L69）

```java
public IngestResult ingestAsync(IncidentRequest request) {
    String fp = request.fingerprint();                               // ① 告警去重指纹：如 "zhiguang-community:redis-hotspot"
    AlertStormAggregator.AcquireResult acquired = stormAggregator.tryAcquirePending(fp);

    if (!acquired.isNew()) {
        // ② ★ 被拦截合并的 199 条重复告警：直接从 existingValue("ACTIVE:run-xxxx") 解析出正在跑的 runId！
        //    贴心返回同一个 SSE 订阅地址 /api/v1/runs/{existingRunId}/stream，让前端直接复看同一场诊断直播！
        String existingRunId = acquired.existingValue().startsWith("ACTIVE:")
                ? acquired.existingValue().substring("ACTIVE:".length())
                : null;
        return new IngestResult(
                false, existingRunId, fp, acquired.mergedCount(),
                existingRunId != null ? "/api/v1/runs/" + existingRunId + "/stream" : null,
                "Merged into active alert-storm window"
        );
    }

    String runId;
    try {
        runId = engine.createRun(request);                           // ③ 阶段一通过 -> 先写 MySQL agent_run 持久化真相源！
        stormAggregator.confirmActive(fp, acquired.pendingToken(), runId); // ④ DB 成功 -> 阶段二转正为 60s ACTIVE:{runId}！
    } catch (RuntimeException ex) {
        stormAggregator.releasePending(fp, acquired.pendingToken()); // ⑤ DB 失败 -> 原子释放占位，彻底防静默丢单！
        throw ex;
    }

    boolean dispatched = dispatchProducer.dispatch(fp, runId);       // ⑥ 异步投递 Kafka Claim & Hand-off 队列削峰
    return new IngestResult(true, runId, fp, 1L, "/api/v1/runs/" + runId + "/stream", ...);
}
```

---

## 四、200 并发风暴沙盘推演（Redis 实时 Key-Value 快照）

以 `BenchmarkAndChaosSuiteTest#exp2`（真实 Redis 8.10.2，200 并发线程同时打向同指纹 `fp`）为例：

| 时刻 | Redis `aegis:agg:window:{fp}` | Redis `aegis:agg:count:{fp}` | TTL | 说明 |
| :---: | :--- | :---: | :---: | :--- |
| **t=0ms** | *(不存在)* | *(不存在)* | — | 200 个并发请求抵达 Redis |
| **t=1ms** | `"PENDING:8a7b6c5d4e3f"` | `"1"` | `5s` | 线程 #17 抢先跑完 `acquire.lua` 返回 `{1, 1, ...}` |
| **t=2ms** | `"PENDING:8a7b6c5d4e3f"` | `"85"` | `5s` | 其余线程依次命中 `else` 分支 `INCR` 返回 `{0, count, ...}` |
| **t=8ms** | `"ACTIVE:run-bench-storm"` | `"120"` | **`60s`** | 线程 #17 写库成功调 `confirm.lua` 续期 60 秒！ |
| **t=106ms** | `"ACTIVE:run-bench-storm"` | **`"200"`** | `60s` | 200 个并发全部结束：**仅创建 1 个 Agent，合并 199 条，省 99.5% Token！** |

---

## 五、小白看源码必卡 5 问（FAQ）

1. **Q：如果线程 #17 拿到 5s `PENDING` 后，还没来得及写完 MySQL 自己进程突然 `kill -9` 了，连 `catch` 里的 `releasePending` 都没机会跑怎么办？**  
   **A**：正因为阶段一故意设置的是 **5 秒极短 TTL**！即使极端 `kill -9` 连 `catch` 都没跑到，最多 5 秒后 Redis 的 `PENDING` 键就会自动过期，第 6 秒的告警就能顺利接管，绝不会像单阶段 `SETNX 60s` 那样丢失整整 1 分钟！

2. **Q：`AlertStormAggregator.java:74` 里为什么写 `((Number) res.get(0)).longValue()`，而不直接强转 `(Long) res.get(0)`？**  
   **A**：防御性编程！不同 Redis 驱动（Lettuce / Jedis）或序列化器反序列化 Lua 返回整数时可能给 `Long` 也可能给 `Integer`，强转 `(Number)` 再 `.longValue()` 永不报 `ClassCastException`。

3. **Q：为什么 `acquire.lua` 里不直接用 `SET ... NX EX` 命令，而是先 `GET` 再 `if not existing then SET`？**  
   **A**：因为被拦截时，我们不仅想知道“没抢到”，还想**一次性把当前 `existing` 值（里面藏着 `ACTIVE:run-xxxx` 的 `runId`！）和 `INCR` 后的最新合并条数**全部返回给调用方！在单线程 Lua 里 `GET` + `SET` 同样 100% 原子，且能一次拿到所有返回值！

4. **Q：万一在 `acquire` 之后、`confirm` 之前，`KEYS[2]`（count 键）在极端情况下过期不见了，`INCR KEYS[2]` 会报错吗？**  
   **A**：不会！Redis 的 `INCR` 对不存在的 Key 会自动视作 `0` 再加 1 变成 `1`，只是没有 TTL；等 `confirm.lua` 执行 `EXPIRE KEYS[2] 60` 时会立刻补上 60 秒过期时间，不会产生永久孤儿键。

5. **Q：告警指纹 `request.fingerprint()` 是怎么拼出来的？**  
   **A**：在 `IncidentRequest.java` 中为 `serviceName + ":" + alertGroup`（如 `zhiguang-community:redis-cache-miss`）。同一微服务下的同一类告警群共享一个 60 秒聚合窗口，但不同微服务或不同告警组互不干扰！

---

## 六、IDEA 逐行 Debug 作业 + 面试升华

### 动手 Debug 实操
打开 `RedisGovernanceAndSseIntegrationTest.java`，在 `AlertStormAggregator.java:68`、`86`、`97` 打 3 个断点并 Debug 运行，亲眼看着本机真实 Redis 8.10.2 执行 3 个 Lua 脚本：先拿 `PENDING` → 模拟 DB 失败调用 `releasePending` 立刻释放 → 再重试成功 `confirmActive` 升级 `ACTIVE:run-xxx`！

### ⚠️ 当前短板
- Redis Cluster 分片集群下，两个键 `aegis:agg:window:{fp}` 和 `aegis:agg:count:{fp}` 需将 `{fp}` 加上花括号作为 **Hash Tag**（如 `aegis:agg:window:{zhiguang:redis}`）才能确保两个 Key 落在同一个 Hash Slot 中执行多 Key Lua 脚本。

### 📌 生产延伸
- 接入真实 Redis Cluster 时统一改造为 `{fingerprint}` Hash Tag，并在 `IncidentIngestService` 中为 Redis 宕机场景增加本地 Caffeine 短期去重降级兜底。

### 💬 一句话面试话术
> **“面对高并发告警风暴，单阶段 `SETNX 60s` 在 DB 写失败时会静默丢单整整一分钟；我们设计了 3 个 Redis Lua 脚本构成两阶段状态机——首条告警先抢 5s `PENDING:{token}` 短占位，MySQL 落库成功再转正 60s `ACTIVE:{runId}`，失败则在 Lua 内原子校验令牌释放杜绝误删他人窗口；真实 Redis 8 压测 200 并发风暴 106ms 压成 1 单，节省 99.5% Token 开销。”**
