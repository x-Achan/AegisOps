-- ============================================================================
-- 告警风暴聚合阶段二确认脚本：仅在 MySQL agent_run 落库成功后调用，正式将窗口续期至 60s
-- KEYS[1] = agg:window:{fingerprint}
-- KEYS[2] = agg:count:{fingerprint}
-- ARGV[1] = expectedPendingToken
-- ARGV[2] = runId
-- ARGV[3] = activeWindowTtlSeconds (如 60 秒)
-- ============================================================================
local cur = redis.call('GET', KEYS[1])
if cur == ('PENDING:' .. ARGV[1]) then
    redis.call('SET', KEYS[1], 'ACTIVE:' .. ARGV[2], 'EX', tonumber(ARGV[3]))
    redis.call('EXPIRE', KEYS[2], tonumber(ARGV[3]))
    return 1
end
return 0
