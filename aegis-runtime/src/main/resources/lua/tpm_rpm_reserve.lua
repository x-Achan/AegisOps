-- ============================================================================
-- LLM 双阶段 TPM + RPM + 单任务 Budget 原子预扣 Lua 脚本（Review R3）
-- KEYS[1] = rl:rpm:{tenant}:{minuteBucket}
-- KEYS[2] = rl:tpm:{tenant}:{minuteBucket}
-- KEYS[3] = rl:budget:{runId}
-- KEYS[4] = rl:res:{runId}:{stepKey}   (预扣存根，用于校准幂等防重复退还)
-- ARGV[1] = estimatedTokens
-- ARGV[2] = maxRpm
-- ARGV[3] = maxTpm
-- ARGV[4] = runBudget
-- ARGV[5] = retryAfterMs               (当前分钟窗口剩余毫秒数)
-- 返回值: {allowed(1/0), reasonCode, retryAfterMs, currentTpm, currentRunBudget}
-- ============================================================================
local est = tonumber(ARGV[1])
local maxRpm = tonumber(ARGV[2])
local maxTpm = tonumber(ARGV[3])
local runBudget = tonumber(ARGV[4])
local retryAfter = tonumber(ARGV[5])

local curRpm = tonumber(redis.call('GET', KEYS[1]) or '0')
local curTpm = tonumber(redis.call('GET', KEYS[2]) or '0')
local curBudget = tonumber(redis.call('GET', KEYS[3]) or '0')

if (curBudget + est) > runBudget then
    return {0, 'RUN_BUDGET_EXCEEDED', 0, curTpm, curBudget}
end
if (curRpm + 1) > maxRpm then
    return {0, 'RPM_EXCEEDED', retryAfter, curTpm, curBudget}
end
if (curTpm + est) > maxTpm then
    return {0, 'TPM_EXCEEDED', retryAfter, curTpm, curBudget}
end

local newRpm = redis.call('INCR', KEYS[1])
if newRpm == 1 then
    redis.call('EXPIRE', KEYS[1], 120)
end

local newTpm = redis.call('INCRBY', KEYS[2], est)
redis.call('EXPIRE', KEYS[2], 120)

local newBudget = redis.call('INCRBY', KEYS[3], est)
redis.call('EXPIRE', KEYS[3], 86400)

-- 记录本次预扣存根（短 TTL 300s），用于阶段二按真实 usage 多退少补
redis.call('SET', KEYS[4], tostring(est), 'EX', 300)

return {1, 'OK', 0, newTpm, newBudget}
