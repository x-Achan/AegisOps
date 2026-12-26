package com.aegisops.common.enums;

/**
 * 工具风险分级：由代码层 PolicyGuard 强管控，绝不依赖 Prompt 软约束。
 */
public enum ToolRiskLevel {
    /** 纯只读查询（指标、日志、慢SQL、Redis 统计），自动放行 */
    L0_READ,
    /** 低风险可逆写操作（如刷新单条非核心缓存、发告警通知），需幂等键校验 */
    L1_LOW_WRITE,
    /** 高危生产变更（版本回滚、流量切换、限流开关变更、大Key清理），强制挂起人工审批 */
    L2_HIGH_WRITE
}
