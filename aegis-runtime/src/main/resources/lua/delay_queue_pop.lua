-- ============================================================================
-- 精确延迟队列原子弹出 Lua 脚本（Redis ZSet：score = triggerEpochMs）
-- KEYS[1] = aegis:delay:dispatch
-- ARGV[1] = nowEpochMs
-- ARGV[2] = batchLimit
-- ============================================================================
local due = redis.call('ZRANGEBYSCORE', KEYS[1], '-inf', ARGV[1], 'LIMIT', 0, tonumber(ARGV[2]))
if #due > 0 then
    redis.call('ZREM', KEYS[1], unpack(due))
end
return due
