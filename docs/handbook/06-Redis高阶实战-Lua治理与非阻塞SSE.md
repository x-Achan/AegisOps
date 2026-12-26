# 第 06 章：Redis 高阶实战——Lua 治理与非阻塞 SSE

> **所属卷**：第三卷 · 持久化运行时与高并发基础设施  
> **对应源码**：`alert_storm_*.lua`、`tpm_rpm_*.lua`、`AlertStormAggregator.java`、`LlmTokenRateLimiter.java`、`RedisStreamSseBroker.java`、`RunStreamController.java`  
> **前置阅读**：[05-MySQL持久化状态机与FencingToken防脑裂.md](./05-MySQL持久化状态机与FencingToken防脑裂.md)

---

## 1. 本章学习目标与知识衔接

在上一章，我们用 MySQL 把单条 Agent 任务的可靠性打磨到了“怎么强杀都不丢、不错、不重”。但如果线上发生雪崩，**1 秒钟涌进来 200 条同源告警**、**100 个并发请求同时打向昂贵的大模型 API**、**几十个前端页面实时盯着流式诊断进度条且中途断网重连**——光靠 MySQL 会被瞬间打穿！

学完本章，你将彻底掌握 AegisOps 基于 **Redis 8** 落地的三大高阶并发治理武器：
1. **两阶段滑动窗口告警风暴聚合（3 个 Lua 脚本）**：如何把 200 并发同源风暴压成 1 个任务（**省 99.5% Token**），同时彻底避免“Redis 抢完锁后 MySQL 写失败导致 60 秒静默丢单”与“非原子释放误删他人窗口”；
2. **LLM 双阶段 TPM + RPM + 单任务 Budget 原子限流（2 个 Lua 脚本）**：如何做到 100 并发突发 **0% 超发**，拿到真实 `usage` 后幂等多退少补精确校准；
3. **跨实例非阻塞分布式 SSE 代理（Streams + 单共享 Pub/Sub）**：彻底规避 Lettuce `XREAD BLOCK` 占满连接池的灾难，实现断网重连 `Last-Event-ID` **0% 丢失、P95 < 1ms 补发**。

### 与《知光知识分享社区》的知识衔接

| 维度 | 《知光社区》里的做法 | AegisOps 里的演进与跃迁 |
| :--- | :--- | :--- |
| **Redis Lua 应用** | 常规原子扣减 / 简单限流（单脚本一步到位） | **多脚本协同状态机**：两阶段 `PENDING -> ACTIVE` 告警去重（带原子回滚释放）+ 双阶段“预扣存根 → 真实 usage 幂等校准” |
| **限流维度** | 按接口 QPS（1 次请求扣 1） | AI 场景专有 **RPM × TPM × 单任务 Budget 三维原子联合管控**（专治大模型响应 Token 长度事前不可知难题） |
| **实时推送** | 普通短轮询或单机内存推送 | **Redis Streams 持久化 + 全节点 1 条共享 Pub/Sub 唤醒 + 非阻塞 `XRANGE` 增量拉取**，天然支持多实例水平扩展与 `Last-Event-ID` 断点续传 |

---

## 2. 前置零基础补课

### 2.1 为什么一定要写 Lua 脚本，而不是在 Java 里调几次 `redisTemplate`？

假设你想实现“检查当前 TPM 够不够，够的话就加上预估 Token”。如果你在 Java 代码里拆成两步：
```java
int cur = Integer.parseInt(redis.opsForValue().get(tpmKey)); // 第 1 次网络 RTT
if (cur + est <= maxTpm) {
    redis.opsForValue().increment(tpmKey, est);              // 第 2 次网络 RTT
}
```
在 100 并发下，这 100 个线程同时读到 `cur = 0`，全都觉得 `0 + 400 <= 10000`，然后 100 个线程一起加 400——最终瞬间冲到 `40,000`，**直接超发 4 倍！**

而 Redis 执行 **Lua 脚本** 时，单线程事件循环会**把整个脚本作为一个不可分割的原子指令一口气跑完**，中间绝不会插进其他客户端的任何命令，而且还能把 4~5 次网络 RTT 压缩成 **1 次 RTT**！

### 2.2 什么是 SSE（Server-Sent Events）？它和 WebSocket 有啥区别？

- **WebSocket**：全双工双向通信（就像打电话，两边都能随时说），协议握手复杂，对普通 HTTP 网关、Nginx 代理要求高；
- **SSE（`Content-Type: text/event-stream`）**：基于标准 HTTP 的**服务端单向流式推送**（就像收音机广播），浏览器原生提供 `EventSource` API，**天然支持断线自动重连并自动在 HTTP 请求头里带上 `Last-Event-ID`**（告诉服务端“我上次断网前收到的最后一条消息 ID 是多少，请把后面的补给我”）。
- ChatGPT、DeepSeek、以及 AegisOps 的流式诊断进度推送，行业标准全部首选 SSE！

---

## 3. 反例推演：三个 Redis 高并发设计“致命深坑”

### 场景一：告警风暴单阶段去重 vs 两阶段 `PENDING -> ACTIVE`

#### ❌ 反例：经典“一刀切” `SETNX` 去重
```lua
-- 朴素写法：首条告警直接占 60 秒窗口
if redis.call('SET', KEYS[1], '1', 'NX', 'EX', 60) then
    return 1 -- 放行去写 MySQL 创建 Agent
else
    return 0 -- 拦截
end
```
- **怎么崩**：第 1 条 P0 告警拿到 60 秒窗口后，去写 MySQL `agent_run` 时刚好遇到数据库主从切换抖动写失败了！结果：**这 60 秒内后面涌进来的 199 条同源 P0 告警全部被 Redis 拦截丢弃，整整 1 分钟线上故障无人接管（静默丢单）！**
- **连带暗坑（P0-3）**：如果为了回滚而在 Java 里写 `if (get(key).equals(token)) del(key)`，在 `get` 和 `del` 之间万一自己 5s 短锁刚好过期、被别人抢去升级成 `ACTIVE:run-new`，Java 紧接着执行 `del(key)` 就把**别人的合法窗口删了**！

#### ✅ 正解：3 个 Lua 脚本闭环（5s `PENDING` → DB 成功再 60s `ACTIVE` → 失败原子 `DEL`）
- `alert_storm_acquire.lua`：首条告警只拿 **5 秒短租约** `PENDING:{token}`；
- DB `engine.createRun(request)` 成功后再调 `alert_storm_confirm.lua`：校验值仍是 `PENDING:{token}` 才升级为 **60 秒** `ACTIVE:{runId}`；
- DB 写失败立刻调 `alert_storm_release.lua`：在 Lua 内部原子校验 `GET == PENDING:{token}` 才删除，绝不误删他人！
- **本机真实 Redis 8.10.2 压测数据（`Exp-2`）**：200 并发同源风暴 **200 → 1** 触发，合并 199 条，节省 **99.5%** 无效 LLM 开销，总耗时仅 **106ms**！

---

### 场景二：大模型限流“事后统计” vs 双阶段“预扣存根 + 真实 usage 幂等校准”

#### ❌ 反例：等大模型响应回来再统计 TPM，或预扣后直接 `DECRBY` 退还
- **事后统计怎么崩**：大模型的回答要 5 秒才回来，这 5 秒内 100 个并发请求全部放行打向上游，瞬间触发厂商 `429 Rate Limit` 封号；
- **无存根退还怎么崩**：如果调用超时重试逻辑把校准函数不小心调了 2 次，每次都把差额退回 Redis，分钟桶 TPM 直接被退成负数，限流形同虚设！

#### ✅ 正解：四键原子预扣 + 存根键 `GET`+`DEL` 一次性校准
- 预扣阶段（`tpm_rpm_reserve.lua`）：单次 Lua 原子校验 `Budget / RPM / TPM` 三道红线，通过后同时扣减并写入短 TTL 存根 `aegis:rl:res:{runId}:{stepKey} = est`；
- 校准阶段（`tpm_rpm_reconcile.lua`）：拿到真实 `actualTokens`（失败时传 `0` 全额退还），先 `GET` 存根——**不存在说明已经校准过，幂等返回 0 绝不重复退还**；存在则立刻 `DEL` 存根并按 `delta = actual - reserved` 精准修正 TPM 和 Budget！
- **本机真实 Redis 8.10.2 压测数据（`Exp-5`）**：100 并发抢 `TPM=10000`（预估 400 / 真实 180），精确放行 **25 个**、拦截 **75 个**（**0% 超发误差**），校准后 TPM 精确回归 `25 × 180 = 4500`！

---

### 场景三：每个 SSE 连接独占一条 Redis `XREAD BLOCK` vs Streams + 单共享 Pub/Sub 非阻塞读

#### ❌ 反例：传统 Redis Streams 阻塞读推 SSE
```java
// 灾难写法！每来一个前端浏览器连接，就开一条线程阻塞等 XREAD BLOCK 0 STREAMS ...
while (connected) {
    List<Record> list = redis.opsForStream().read(StreamReadOptions.empty().block(Duration.ofSeconds(30)), ...);
}
```
- **怎么崩**：Spring Boot 默认使用 **Lettuce** 客户端，Lettuce 默认全进程**共用一条 Netty 连接**！一旦调用 `XREAD BLOCK` 阻塞命令，Lettuce 必须为每个阻塞读**单独新建一条独占 TCP 连接**。线上只要同时有 500 个运维人员打开控制台看进度，瞬间吃光 500 条 Redis 连接，把业务集群连接数打爆！

#### ✅ 正解：数据面（Streams）与通知面（单条 Pub/Sub）彻底解耦！
- **写路径（Worker 节点）**：`XADD aegis:sse:run:{runId} MAXLEN ~ 2000`（数据落盘并拿到严格递增 Entry ID）+ `PUBLISH aegis:sse:notify:{runId} entryId`（只发 20 字节轻量唤醒信号，不传业务载荷）；
- **读路径（所有网关节点）**：**整台 Java 节点无论连了 10 个还是 5000 个浏览器，都只占用 1 条共享 Redis Pub/Sub 连接**监听 `aegis:sse:notify:*`！收到唤醒后，立刻通过常规共享连接发起**非阻塞 `XRANGE (lastSentId +`** 拉取增量事件推送给浏览器；
- **断线重连**：浏览器重连换到另一台网关实例并带上 `Last-Event-ID`，新网关立刻用非阻塞 `XRANGE (Last-Event-ID +` 把断网期间漏掉的全部事件补发齐，无缝衔接实时流！
- **本机真实 Redis 8.10.2 压测数据（`Exp-6`）**：20 并发 Run 全部在事件 2 后强行断网重连，补发事件 **60/60（丢失率 0.0%）**，Replay P95 延迟 **`< 1ms`**！

---

## 4. 核心架构与真实源码逐行拆解

### 4.1 告警风暴两阶段三脚本逐行拆解

#### ① 阶段一抢占脚本：`alert_storm_acquire.lua`（L1-L19）
```lua
-- KEYS[1] = aegis:agg:window:{fingerprint}
-- KEYS[2] = aegis:agg:count:{fingerprint}
-- ARGV[1] = pendingToken   ARGV[2] = pendingTtlSeconds (默认 5s)
local existing = redis.call('GET', KEYS[1])
if not existing then
    -- 首条告警：只占 5 秒短租约，等 MySQL 真正落库后再转正
    redis.call('SET', KEYS[1], 'PENDING:' .. ARGV[1], 'EX', tonumber(ARGV[2]))
    redis.call('SET', KEYS[2], '1', 'EX', tonumber(ARGV[2]))
    return {1, 1, 'PENDING:' .. ARGV[1]}
else
    -- 窗口内重复告警：原子累加计数并直接返回 MERGED(0)，拦截不创建新 Agent
    local count = redis.call('INCR', KEYS[2])
    return {0, count, existing}
end
```

#### ② 阶段二转正脚本：`alert_storm_confirm.lua`（L1-L15）与回滚脚本：`alert_storm_release.lua`（L1-L12）
```lua
-- confirm: 校验 token 匹配，才把短租约转正为 60 秒 ACTIVE:{runId}
local cur = redis.call('GET', KEYS[1])
if cur == ('PENDING:' .. ARGV[1]) then
    redis.call('SET', KEYS[1], 'ACTIVE:' .. ARGV[2], 'EX', tonumber(ARGV[3]))
    redis.call('EXPIRE', KEYS[2], tonumber(ARGV[3]))
    return 1
end
return 0
```
```lua
-- release: DB 写失败时原子校验 token 后释放，绝不误删他人已抢占的窗口！
if redis.call('GET', KEYS[1]) == ('PENDING:' .. ARGV[1]) then
    redis.call('DEL', KEYS[1], KEYS[2])
    return 1
end
return 0
```

在 `IncidentIngestService.java:39-69` 中，Java 侧用极其干净的 `try-catch` 将三步串成闭环：
```java
AlertStormAggregator.AcquireResult acquired = stormAggregator.tryAcquirePending(fp);
if (!acquired.isNew()) {
    // 直接复用已有活跃窗口的 runId 与 SSE 流地址，告诉调用方“已合并”
    return new IngestResult(false, existingRunId, fp, acquired.mergedCount(), ...);
}
try {
    runId = engine.createRun(request);                              // MySQL 落盘
    stormAggregator.confirmActive(fp, acquired.pendingToken(), runId); // 转正 60s
} catch (RuntimeException ex) {
    stormAggregator.releasePending(fp, acquired.pendingToken());    // 原子释放，防静默丢单
    throw ex;
}
```

---

### 4.2 LLM 双阶段限流两脚本与跨分钟防漂移

#### ① 预扣脚本：`tpm_rpm_reserve.lua`（L14-L48）
```lua
local curRpm    = tonumber(redis.call('GET', KEYS[1]) or '0')
local curTpm    = tonumber(redis.call('GET', KEYS[2]) or '0')
local curBudget = tonumber(redis.call('GET', KEYS[3]) or '0')

-- 严格三道红线校验（单任务预算 -> 分钟 RPM -> 分钟 TPM），任何一项超限原子拒绝且不做任何写入！
if (curBudget + est) > runBudget then return {0, 'RUN_BUDGET_EXCEEDED', 0, curTpm, curBudget} end
if (curRpm + 1) > maxRpm        then return {0, 'RPM_EXCEEDED', retryAfter, curTpm, curBudget} end
if (curTpm + est) > maxTpm      then return {0, 'TPM_EXCEEDED', retryAfter, curTpm, curBudget} end

-- 全部通过：一次原子递增三个计数器 + 写入 300s 预扣存根 KEYS[4]
local newRpm = redis.call('INCR', KEYS[1])
if newRpm == 1 then redis.call('EXPIRE', KEYS[1], 120) end
local newTpm    = redis.call('INCRBY', KEYS[2], est);    redis.call('EXPIRE', KEYS[2], 120)
local newBudget = redis.call('INCRBY', KEYS[3], est);    redis.call('EXPIRE', KEYS[3], 86400)
redis.call('SET', KEYS[4], tostring(est), 'EX', 300)
return {1, 'OK', 0, newTpm, newBudget}
```

#### ② 校准脚本：`tpm_rpm_reconcile.lua`（L9-L31）
```lua
local reservedStr = redis.call('GET', KEYS[3])
if not reservedStr then
    -- 存根不存在说明已校准过，幂等返回 0，绝不重复扣减/退还！
    return {0, 0, tonumber(redis.call('GET', KEYS[1]) or '0'), tonumber(redis.call('GET', KEYS[2]) or '0')}
end
redis.call('DEL', KEYS[3]) -- 先删存根保证一次性语义

local delta = tonumber(ARGV[1]) - tonumber(reservedStr) -- 实际 - 预估（负数退还、正数补扣）
local newTpm = math.max(0, tonumber(redis.call('GET', KEYS[1]) or '0') + delta) -- 代码中用 if < 0 归零保护
redis.call('SET', KEYS[1], tostring(newTpm), 'EX', 120)

local newBudget = tonumber(redis.call('GET', KEYS[2]) or '0') + delta
if newBudget < 0 then newBudget = 0 end
redis.call('SET', KEYS[2], tostring(newBudget), 'EX', 86400)
return {1, delta, newTpm, newBudget}
```

> **神级细节（跨分钟桶防漂移）**：仔细看 `LlmTokenRateLimiter.java:25-33` 的 `ReserveDecision` 返回值里专门带回了 **`long minuteBucket`**！为什么？  
> 假设请求在 `12:00:58` 发起预扣（落在第 `N` 分钟桶），大模型思考 5 秒在 `12:01:03` 才返回结果。如果校准时重新算 `Instant.now() / 60_000`，就会把差额错退到第 `N+1` 分钟桶里！把预扣时的 `reserve.minuteBucket()` 原封不动传给 `reconcile(...)`，并且桶 TTL 设为 `120s`（2 分钟），彻底封死跨分钟边界账目错位！

---

### 4.3 跨实例非阻塞 SSE 网关：`RedisStreamSseBroker.java`

先看读写全链路架构图：

```mermaid
flowchart LR
    subgraph Worker["Worker 实例 (任意节点)"]
        Eng["HybridAgentEngine"] --> Pub["publish(runId, type, payload)"]
        Pub -- "1. 持久化(MAXLEN ~ 2000)" --> Stream[("Redis Stream<br/>aegis:sse:run:{runId}")]
        Pub -- "2. 20B 轻量唤醒信号" --> PubSub(("Redis Pub/Sub<br/>aegis:sse:notify:{runId}"))
    end

    subgraph Gateway["SSE 网关实例 (全节点仅 1 条 Pub/Sub 连接)"]
        SubMgr["RedisMessageListenerContainer<br/>PatternTopic(aegis:sse:notify:*)"]
        PubSub -- "唤醒" --> SubMgr
        SubMgr --> Drain["drainToSubscriber()<br/>ReentrantLock.tryLock()"]
        Drain -- "3. 非阻塞 XRANGE (lastSentId +" --> Stream
        Drain -- "4. 顺序发送 + 更新游标" --> Emitter["SseEmitter"]
    end

    Browser["前端 EventSource<br/>(断网重连自动带 Last-Event-ID)"] <--> Emitter
```

对照核心源码 `RedisStreamSseBroker.java:149-238` 的 4 个关键设计：
1. **单连接监听所有 Run（L65-L69）**：初始化时只创建 **1 个** `RedisMessageListenerContainer` 订阅 `PatternTopic("aegis:sse:notify:*")`，与在线前端连接数完全脱钩；
2. **先补历史再接实时（`subscribe`, L132-L146）**：浏览器刚连上或断网重连时，把订阅放进 `subscribers` Map 后立刻调用 `drainToSubscriber(sub)`，用 `Range.rightUnbounded(Range.Bound.exclusive(lastEventId))`（即 Redis `XRANGE (lastEventId +` 开区间查询）把漏掉的历史事件一次补齐；
3. **无 `synchronized` 的并发推流保护（`ClientSubscription`, L226-L237）**：每个前端连接配一把独立的 `ReentrantLock`（坚守 JDK 21 防 Pinning 铁律）。当实时唤醒 `onMessage` 与初始补发/15s 心跳同时触发时，`sub.lock.tryLock()` 确保同一条 `SseEmitter` 严格按 Entry ID 递增顺序写入，既不乱序也不重复，遇到终态事件（`RUN_COMPLETED` / `RUN_FAILED` / `RUN_CANCELLED`）自动 `emitter.complete()` 释放连接；
4. **破除 Nginx 缓冲（`RunStreamController.java:32-33`）**：显式设置 `X-Accel-Buffering: no` 与 `Cache-Control: no-cache`——在线上挂了 Nginx 反向代理时，如果不加这个响应头，Nginx 会把 SSE 分片攒满 4KB 缓冲才吐给浏览器，前端看起来就像“卡死 10 秒后突然一下蹦出全部内容”！

---

## 5. IDEA Debug 断点追踪路线

本机已装有真实 **Redis 8.10.2**，以下所有测试都会自动拉起独立随机端口的真 Redis 实例执行真实 Lua 与 Streams，零外部依赖、零端口冲突！

1. **运行全套治理与 SSE 集成测试**：打开 `RedisGovernanceAndSseIntegrationTest.java`，直接点击类左侧绿色三角跑完所有用例（覆盖告警风暴两阶段、DB 失败释放、TPM 预扣+真实 usage 校准+重复校准幂等、跨实例 SSE 断线补发）。
2. **推荐单步断点清单**：
   - **断点 1**：`AlertStormAggregator.java:68`（执行 `alert_storm_acquire.lua`）——观察返回的 `res` 列表 `[1, 1, "PENDING:..."]` 与第二次调用返回的 `[0, 2, "PENDING:..."]`；
   - **断点 2**：`LlmTokenRateLimiter.java:114`（执行 `tpm_rpm_reconcile.lua`）——观察第一次校准返回 `reconciled=true, deltaTokens=-220`，紧接着再调一次返回 `reconciled=false, deltaTokens=0`（幂等防双退！）；
   - **断点 3**：`RedisStreamSseBroker.java:104`（`readEventsAfter` 非阻塞 `XRANGE`）——观察传入事件 2 的 `entryId` 后精准返回事件 3、4、5，不包含事件 1、2。
3. **跑真机压测看数据**：运行 `BenchmarkAndChaosSuiteTest` 中的 `exp2`（200 并发告警风暴）、`exp5`（100 并发 TPM 精度）、`exp6`（20 并发 SSE 续传）。

---

## 6. 避坑与面试升华

### ⚠️ 当前短板（坦诚认知）
1. **Redis Cluster 跨槽限制**：`alert_storm_acquire.lua` 同时操作了 `aegis:agg:window:{fp}` 和 `aegis:agg:count:{fp}`，`tpm_rpm_reserve.lua` 同时操作了 4 个 Key。在单机 / Sentinel 下完美运行；但如果升级到 Redis Cluster 分片集群，必须用花括号 **Hash Tag**（如 `aegis:agg:window:{fp}`）把同一脚本的 Key 绑定到同一个 Hash Slot（且 `tpm_rpm_reserve.lua` 里 tenant 桶和 runId 预算键属于不同维度，Cluster 下需拆分或同槽设计）。
2. **Pub/Sub 通配符广播放大**：当后端网关节点扩容到几十台且并发 Run 达到万级时，`PatternTopic("aegis:sse:notify:*")` 会把所有 Run 的通知广播给每一台网关（即使那台网关上没有该 Run 的订阅者），造成多余的网络读放大。
3. **`tryLock()` 竞争跳过延迟**：在 `drainToSubscriber` 中如果正忙着推上一批数据时新唤醒到达，`tryLock()` 返回 `false` 直接跳过，极端情况下若最后一条消息刚好撞上锁释放瞬间，需等待下一次事件或 15s 心跳兜底拉取（可在解锁后二次校验最新 ID 消除该窗口）。

### 📌 生产延伸
1. **Redis Cluster 适配**：在 Key 命名中引入 `{tenant}` Hash Tag 保证同租户限流键落入同一分片；将单任务 Budget 校验放到本地或独立脚本中解耦跨槽依赖。
2. **精准频道订阅替代 `PSUBSCRIBE *`**：改为按本机实际活跃连接动态 `SUBSCRIBE aegis:sse:notify:{runId}`，并在最后一个客户端断开时 `UNSUBSCRIBE`，把跨网关无效广播降到零。
3. **Redis 宕机降级保护**：生产上为限流器增加本地 Guava/Caffeine 令牌桶降级兜底，防止 Redis 集群故障时限流直接失效放行洪峰或把整站请求全拒绝。

### 💬 一句话面试话术

> **Q：你们是怎么用 Redis 做告警去重、大模型限流和跨实例 SSE 推流的？踩过什么坑？**  
> **话术**：“三块全基于真实 Redis 8 落地且都绕开了经典生产坑：告警风暴用两阶段 Lua（5s `PENDING` 短租约 → MySQL 落库成功才转正 60s `ACTIVE` → 失败原子释放），200 并发风暴压成 1 单省 99.5% Token 且杜绝 DB 失败丢单；大模型限流用双阶段 Lua（发请求前原子预扣 RPM/TPM/Budget 并写存根，拿到真实 `usage` 按原 `minuteBucket` 幂等多退少补），100 并发 0% 超发；跨实例 SSE 摒弃了会打爆 Lettuce 连接池的 `XREAD BLOCK`，采用 Redis Streams 持久化 + 全节点 1 条共享 Pub/Sub 唤醒 + 非阻塞 `XRANGE` 增量拉取，20 并发断网 `Last-Event-ID` 补发丢失率 0%。”
