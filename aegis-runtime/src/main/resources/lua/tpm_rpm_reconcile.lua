-- ============================================================================
-- LLM 双阶段 TPM/Budget 后置校准 Lua 脚本：拿到真实 usage 后多退少补（幂等防重复退还）
-- KEYS[1] = rl:tpm:{tenant}:{minuteBucket}
-- KEYS[2] = rl:budget:{runId}
-- KEYS[3] = rl:res:{runId}:{stepKey}
-- ARGV[1] = actualTokens
-- 返回值: {reconciled(1/0), deltaTokens, adjustedTpm, adjustedBudget}
-- ============================================================================
local reservedStr = redis.call('GET', KEYS[3])
if not reservedStr then
    -- 已被校准过或已过期，幂等返回 0 绝不重复扣减/退还
    local curTpm = tonumber(redis.call('GET', KEYS[1]) or '0')
    local curBudget = tonumber(redis.call('GET', KEYS[2]) or '0')
    return {0, 0, curTpm, curBudget}
end

redis.call('DEL', KEYS[3])

local reserved = tonumber(reservedStr)
local actual = tonumber(ARGV[1])
local delta = actual - reserved

local newTpm = tonumber(redis.call('GET', KEYS[1]) or '0') + delta
if newTpm < 0 then newTpm = 0 end
redis.call('SET', KEYS[1], tostring(newTpm), 'EX', 120)

local newBudget = tonumber(redis.call('GET', KEYS[2]) or '0') + delta
if newBudget < 0 then newBudget = 0 end
redis.call('SET', KEYS[2], tostring(newBudget), 'EX', 86400)

return {1, delta, newTpm, newBudget}
