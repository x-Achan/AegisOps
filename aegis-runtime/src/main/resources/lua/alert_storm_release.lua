-- ============================================================================
-- 告警风暴占位原子释放脚本（修复 Review P0-3：杜绝 GET+DEL 非原子竞态误删他人 ACTIVE 窗口）
-- KEYS[1] = agg:window:{fingerprint}
-- KEYS[2] = agg:count:{fingerprint}
-- ARGV[1] = expectedPendingToken
-- 返回值: 1 = 匹配并已原子删除; 0 = 已被他人覆盖或已过期，未删除
-- ============================================================================
if redis.call('GET', KEYS[1]) == ('PENDING:' .. ARGV[1]) then
    redis.call('DEL', KEYS[1], KEYS[2])
    return 1
end
return 0
