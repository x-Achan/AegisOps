-- ============================================================================
-- 两阶段告警风暴聚合 Lua 脚本（Review D3：杜绝 Redis 吃掉首条告警后 DB 写失败导致静默丢单）
-- KEYS[1] = agg:window:{fingerprint}   (状态: PENDING:{token} 或 ACTIVE:{runId})
-- KEYS[2] = agg:count:{fingerprint}    (窗口内聚合告警条数)
-- ARGV[1] = pendingToken               (本次请求临时占位令牌)
-- ARGV[2] = pendingTtlSeconds          (阶段一短 TTL，如 5 秒)
-- 返回值: {statusCode, mergedCount, existingValue}
--   statusCode = 1 -> NEW_PENDING (首条告警拿到短租约，业务层应立即落库 MySQL 后调用 confirmActive)
--   statusCode = 0 -> MERGED      (窗口内重复告警，已原子累加计数，直接拦截不触发新 Agent)
-- ============================================================================
local existing = redis.call('GET', KEYS[1])
if not existing then
    redis.call('SET', KEYS[1], 'PENDING:' .. ARGV[1], 'EX', tonumber(ARGV[2]))
    redis.call('SET', KEYS[2], '1', 'EX', tonumber(ARGV[2]))
    return {1, 1, 'PENDING:' .. ARGV[1]}
else
    local count = redis.call('INCR', KEYS[2])
    return {0, count, existing}
end
