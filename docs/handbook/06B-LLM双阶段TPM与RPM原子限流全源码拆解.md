# 06B - LLM 双阶段 TPM/RPM/Budget 原子限流全源码拆解

> **所属卷**：第三卷 · MySQL 持久化内核、Redis 高阶治理与异步安全底座  
> **阅读难度**：★★★☆☆（AI 后端独有高频难题：专治“大模型响应 Token 长度事前不可知”）  
> **前置阅读**：[06A-RedisLua零基础入门与两阶段告警风暴聚合全源码拆解.md](./06A-RedisLua零基础入门与两阶段告警风暴聚合全源码拆解.md)

---

## 本课源码定位导航表

| 涉及文件（相对仓库根目录） | 核心文件 / 类 | 关键方法 / 脚本 | 起止行号 |
| :--- | :--- | :--- | :---: |
| `aegis-runtime/src/main/resources/lua/tpm_rpm_reserve.lua` | 阶段一预扣脚本 | 三维红线校验 + 原子预扣 + 写 300s 预扣存根 | L1–L48 |
| `aegis-runtime/src/main/resources/lua/tpm_rpm_reconcile.lua` | 阶段二校准脚本 | 查删存根（幂等防双退）+ `delta` 多退少补 | L1–L31 |
| `aegis-runtime/src/main/java/com/aegisops/runtime/governance/LlmTokenRateLimiter.java` | 双阶段限流器 | `reserve()` / `reconcile()` / `syncRunBudgetFromDb()` | L1–L159 |
| `aegis-runtime/src/main/java/com/aegisops/runtime/engine/HybridAgentEngine.java` | 调用处与异常退还 | `invokeLlmWithRateLimitAndBackpressure()` | L473–L515 |

---

## 一、零基础通识课：为什么传统 QPS 限流治不住大模型？

在《知光社区》里，给点赞接口做限流很简单：用滑动窗口或令牌桶卡死 **1000 QPS** 就行，因为每次点赞请求消耗的 CPU 和带宽几乎一样。

**但大模型（DeepSeek / GPT / 通义千问）的计费与厂商限额有两个残酷特点**：
1. **三维限制同时生效**：
   - **RPM（Requests Per Minute）**：每分钟最多发多少次请求；
   - **TPM（Tokens Per Minute）**：每分钟最多消耗多少输入+输出 Token（**核心瓶颈！** 1 次简单问答才 300 Token，1 次带长日志的多轮排障可能吃掉 **8,000 Token**！）；
   - **Run Budget（单任务总预算）**：防止单个异常任务把整个租户的钱烧干。
2. **最大的矛盾——“事前不知道真实 Token 数”**：
   - 发起 HTTP 请求之前，你根本不知道大模型这次会回答 50 个字还是 1500 个字！
   - **❌ 如果等响应回来再扣（事后统计）**：大模型要思考 5 秒才回包，这 5 秒内 100 个并发请求全部放行打出去，瞬间超发 10 倍直接触发厂商 `429 Rate Limit` 封号！
   - **✅ 正确解法（类似“住酒店先刷预授权，退房多退少补”）**：
     - **阶段一（入住预授权 `reserve`）**：发请求前按保守预估值（`estimatedTokens`）原子扣减 RPM、TPM、Budget，并记下一张 300 秒有效的**预扣存根**；
     - **阶段二（退房结算 `reconcile`）**：响应回来拿到真实 `usage.total_tokens`（失败/超时则按 `0` 结算），凭存根计算差额 `delta = actual - reserved` **原子多退少补**，并立刻撕毁存根防止重复退还！

---

## 二、完整源码逐行精读

### 2.1 阶段一原子预扣脚本：`tpm_rpm_reserve.lua`（全量 48 行逐行注解）

```lua
-- KEYS[1] = aegis:rl:rpm:{tenant}:{minuteBucket}  （租户分钟请求数桶）
-- KEYS[2] = aegis:rl:tpm:{tenant}:{minuteBucket}  （租户分钟 Token 数桶）
-- KEYS[3] = aegis:rl:budget:{runId}               （单任务累计 Token 预算桶）
-- KEYS[4] = aegis:rl:res:{runId}:{stepKey}        （本次调用的预扣存根，防重复校准！）
-- ARGV[1]=estimatedTokens, ARGV[2]=maxRpm, ARGV[3]=maxTpm, ARGV[4]=runBudget, ARGV[5]=retryAfterMs

local est        = tonumber(ARGV[1])
local maxRpm     = tonumber(ARGV[2])
local maxTpm     = tonumber(ARGV[3])
local runBudget  = tonumber(ARGV[4])
local retryAfter = tonumber(ARGV[5])

-- ① 先一次性读出当前三个维度的实时计数（不存在按 '0' 处理）
local curRpm    = tonumber(redis.call('GET', KEYS[1]) or '0')
local curTpm    = tonumber(redis.call('GET', KEYS[2]) or '0')
local curBudget = tonumber(redis.call('GET', KEYS[3]) or '0')

-- ② ★ 严格按优先级校验三道红线！注意：任何一道不通过立刻 return，绝不修改任何一个 Key（全有或全无原子性）！
--    先判 RUN_BUDGET_EXCEEDED（不可重试硬熔断，retryAfter=0），再判 RPM / TPM（可重试限流，带回当前分钟剩余毫秒数）
if (curBudget + est) > runBudget then
    return {0, 'RUN_BUDGET_EXCEEDED', 0, curTpm, curBudget}
end
if (curRpm + 1) > maxRpm then
    return {0, 'RPM_EXCEEDED', retryAfter, curTpm, curBudget}
end
if (curTpm + est) > maxTpm then
    return {0, 'TPM_EXCEEDED', retryAfter, curTpm, curBudget}
end

-- ③ 三道红线全通过：原子递增三个计数器！
--    ★ 注意分钟桶的 TTL 是 120 秒（2 分钟），而不是 60 秒！
--      为什么必须设 120 秒？为了给“跨分钟边界发起、下一分钟才回包校准”的请求留足 60 秒安全校准窗口！
local newRpm = redis.call('INCR', KEYS[1])
if newRpm == 1 then
    redis.call('EXPIRE', KEYS[1], 120)
end

local newTpm = redis.call('INCRBY', KEYS[2], est)
redis.call('EXPIRE', KEYS[2], 120)

local newBudget = redis.call('INCRBY', KEYS[3], est)
redis.call('EXPIRE', KEYS[3], 86400)                -- 单任务预算保留 24 小时

-- ④ ★ 写入预扣存根（短 TTL 300s）：记录本次到底预扣了多少，作为阶段二幂等校准的唯一凭证！
redis.call('SET', KEYS[4], tostring(est), 'EX', 300)

return {1, 'OK', 0, newTpm, newBudget}
```

---

### 2.2 阶段二幂等校准脚本：`tpm_rpm_reconcile.lua`（全量 31 行逐行注解）

```lua
-- KEYS[1] = aegis:rl:tpm:{tenant}:{minuteBucket}
-- KEYS[2] = aegis:rl:budget:{runId}
-- KEYS[3] = aegis:rl:res:{runId}:{stepKey}         （阶段一写下的预扣存根）
-- ARGV[1] = actualTokens                           （成功传真实 usage，失败/429 传 0 全额退还！）

local reservedStr = redis.call('GET', KEYS[3])      -- ① 先查预扣存根还在不在！
if not reservedStr then
    -- ② ★ 幂等铁盾：存根不存在（说明已经被校准过一次，或已过期），直接返回 0，绝不重复扣减或退成负数！
    local curTpm    = tonumber(redis.call('GET', KEYS[1]) or '0')
    local curBudget = tonumber(redis.call('GET', KEYS[2]) or '0')
    return {0, 0, curTpm, curBudget}
end

redis.call('DEL', KEYS[3])                          -- ③ ★ 立刻撕毁存根！保证后续任何重调都命中上面的幂等短路！

local reserved = tonumber(reservedStr)
local actual   = tonumber(ARGV[1])
local delta    = actual - reserved                  -- ④ 计算差额：预估 400、实际 180 -> delta = -220（退还 220！）
                                                    --            预估 400、实际 650 -> delta = +250（补扣 250！）

-- ⑤ 更新分钟 TPM 桶，带 >= 0 归零下限保护，绝不出现负数污染！
local newTpm = tonumber(redis.call('GET', KEYS[1]) or '0') + delta
if newTpm < 0 then newTpm = 0 end
redis.call('SET', KEYS[1], tostring(newTpm), 'EX', 120)

-- ⑥ 同步修正单任务 Budget 桶
local newBudget = tonumber(redis.call('GET', KEYS[2]) or '0') + delta
if newBudget < 0 then newBudget = 0 end
redis.call('SET', KEYS[2], tostring(newBudget), 'EX', 86400)

return {1, delta, newTpm, newBudget}
```

---

### 2.3 Java 侧跨分钟防漂移与 DB 对账：`LlmTokenRateLimiter.java`（L71–L142）

```java
public ReserveDecision reserve(
        String tenantKey, String runId, String stepKey,
        int estimatedTokens, int maxRpm, int maxTpm, int runBudget
) {
    long nowMs = Instant.now().toEpochMilli();
    // ① 计算当前所在的自然分钟桶号（例如 2026-12-27 12:00:xx 全部落入同一个整数 minuteBucket）
    long minuteBucket = nowMs / 60_000L;
    // ② 计算距离下一分钟零点还剩多少毫秒（至少 500ms），供限流泊车精准定闹钟！
    long retryAfterMs = Math.max(500L, ((minuteBucket + 1) * 60_000L) - nowMs);

    if (!redisEnabled) {
        return new ReserveDecision(true, "OK", 0L, estimatedTokens, estimatedTokens, minuteBucket);
    }

    List<String> keys = List.of(
            rpmKey(tenantKey, minuteBucket),
            tpmKey(tenantKey, minuteBucket),
            budgetKey(runId),
            reservationKey(runId, stepKey)
    );
    List<?> res = redisTemplate.execute(reserveScript, keys,
            String.valueOf(estimatedTokens), String.valueOf(maxRpm),
            String.valueOf(maxTpm), String.valueOf(runBudget), String.valueOf(retryAfterMs));
    ...
    // ③ ★ 把 minuteBucket 原封不动塞进 ReserveDecision 返回给调用方！
    return new ReserveDecision(allowed, reason, retryMs, curTpm, curBudget, minuteBucket);
}

// ④ 校准时强制要求调用方把刚才预扣拿到的 minuteBucket 传回来！
public ReconcileResult reconcile(String tenantKey, String runId, String stepKey, long minuteBucket, int actualTokens) {
    if (!redisEnabled) return new ReconcileResult(true, 0L, actualTokens, actualTokens);
    List<String> keys = List.of(
            tpmKey(tenantKey, minuteBucket),   // ★ 精准退回到原分钟桶，彻底解决 12:00:58 -> 12:01:03 跨分钟错退！
            budgetKey(runId),
            reservationKey(runId, stepKey)
    );
    List<?> res = redisTemplate.execute(reconcileScript, keys, String.valueOf(actualTokens));
    ...
}

// ⑤ ★ 崩溃预算防泄漏对账（由 DurableReconciler 崩溃恢复时调用！）：
//    直接以 MySQL agent_step_log 真实累计消耗覆盖 Redis 预算键，清零崩溃前未校准的脏预扣！
public void syncRunBudgetFromDb(String runId, int authoritativeTokensUsed) {
    if (!redisEnabled) return;
    redisTemplate.opsForValue().set(budgetKey(runId), String.valueOf(Math.max(0, authoritativeTokensUsed)),
            java.time.Duration.ofHours(24));
}
```

---

## 三、双沙盘推演：100 并发压测 & 跨分钟边界实战

### 沙盘 1：`Exp-5` 100 并发突发压测（真 Redis 8.10.2 实测）
- 条件：`maxTpm = 10,000`，每次预估 `est = 400`，真实消耗 `actual = 180`；
- **阶段一（100 线程并发冲入 `tpm_rpm_reserve.lua`）**：
  - 前 25 个线程依次将 `curTpm` 从 `0 -> 400 -> 800 -> ... -> 10,000`，全部返回 `{1, 'OK'}` 放行；
  - 第 26~100 个线程看到 `10000 + 400 > 10000`，全部原子返回 `{0, 'TPM_EXCEEDED', retryAfterMs}` 拦截 → **超发误差 0%！**
- **阶段二（25 个放行请求拿到真实 `actual = 180` 调 `reconcile`）**：
  - 每个线程计算 `delta = 180 - 400 = -220`，从 `10,000` 退还 `25 × 220 = 5,500`；
  - 最终分钟 TPM 精确归位 **`4,500`**（严格等于 `25 × 180`）！

### 沙盘 2：跨分钟边界（`12:00:58` 发起 → `12:01:03` 回包）
- `12:00:58`：`minuteBucket = 29973600`，扣在 `aegis:rl:tpm:zhiguang:29973600`（TTL=120s，到 `12:02:58` 才过期）；
- `12:01:03`：大模型回包，`reconcile()` 使用 `reserve.minuteBucket() == 29973600` 精准退回旧桶，**完全不污染新分钟桶 `29973601` 的额度！**

---

## 四、小白看源码必卡 5 问（FAQ）

1. **Q：为什么 `reconcile.lua` 只校准了 TPM 和 Budget，没有把 RPM 退还回去？**  
   **A**：因为那次 HTTP 请求确实已经发往大模型厂商了（消耗了 1 次 RPM 配额），无论回答是 180 Token 还是报错，厂商的 RPM 计数器都不会退还给你；所以只有变长的 TPM 和单任务 Budget 需要按真实 `usage` 校准！

2. **Q：为什么在 `HybridAgentEngine` 里，要把 `tokenRateLimiter.reserve()` 下沉放进 `executeLlmTurnDurable` 的 lambda 回调里面？**  
   **A**：因为如果本轮是崩溃恢复 Replay 命中 DB 缓存，压根不需要发请求给大模型！如果把 `reserve()` 写在 `executeLlmTurnDurable` 外面，重放 3 轮历史步骤就会白白扣掉 3 次 RPM/TPM 额度；下沉进回调后，**Replay 命中零限流损耗！**

3. **Q：万一 `actualTokens` 比 `estimatedTokens` 更大（比如预估 400、模型话痨吐了 1200），`reconcile` 补扣 `+800` 会不会让该分钟轻微超过 `maxTpm`？**  
   **A**：是的，单次请求末尾可能存在极小幅度的尾部补扣浮动（这是所有双阶段预扣系统的固有数学边界）。工程上通过将预估公式定得略偏保守（`messages.length() / 3 + 512`）以及给上游厂商真实配额留出 10% 安全缓冲来彻底避免打穿上游 429！

4. **Q：如果 `reconcile.lua` 校验完发现 `newTpm` 因为某种原因算成负数，为什么要 `if newTpm < 0 then newTpm = 0 end`？**  
   **A**：防御性归零保护！假设某次运维手动 `FLUSHDB` 清了 Redis、或者极端场景下桶键刚好过期重建后才收到晚到的校准，若不做 `>= 0` 保护直接 `0 + (-220) = -220`，下一轮就会多放行 220 Token 漏洞！

5. **Q：为什么限流器的 `tenantKey` 传的是 `request.serviceName()`？**  
   **A**：实现**按微服务/业务租户维度隔离配额**！这样即使某一个非核心微服务发疯狂刷告警，也只会用光它自己的分钟配额，绝不会把核心交易服务的排障大模型额度抢光。

---

## 五、IDEA 逐行 Debug 作业 + 面试升华

### 动手 Debug 实操
运行 `BenchmarkAndChaosSuiteTest#exp5_tpmDualPhaseReserveAndReconcilePrecision`（L344）和 `RedisGovernanceAndSseIntegrationTest` 的限流用例，在 `LlmTokenRateLimiter.java:114` 打断点，亲眼验证：同一 `stepKey` 连续调用两次 `reconcile()`，第 1 次 `reconciled=true, delta=-220`，第 2 次 `reconciled=false, delta=0`！

### ⚠️ 当前短板
- Redis Cluster 分片集群下，`tpm_rpm_reserve.lua` 同时操作了按 `{tenant}` 划分的 RPM/TPM 键和按 `{runId}` 划分的 Budget/存根键，跨槽无法在单个 Lua 脚本中原子执行。

### 📌 生产延伸
- 接入 Redis Cluster 时，拆分为两步：① 单任务 Budget 校验交给本地状态或单键 `INCRBY`；② 租户级 RPM/TPM 预扣键全部带 `{tenant}` Hash Tag（如 `aegis:rl:tpm:{zhiguang}:29973600`），完美兼容 Cluster 分片！

### 💬 一句话面试话术
> **“大模型限流最大难点是响应 Token 长度事前不可知：我们用两个 Redis Lua 脚本实现了‘预扣存根 + 真实 usage 幂等校准’双阶段限流，同时管控 RPM/TPM/单任务 Budget 三道红线，调用失败立刻按 `actual=0` 全额退还，通过透传原 `minuteBucket` + 120s 桶 TTL 解决跨分钟退错桶，并在崩溃恢复时按 MySQL `agent_step_log` 校准 Redis 防泄漏；100 并发压测实现 0% 超发误差、校准后精确归位 4500/4500。”**
