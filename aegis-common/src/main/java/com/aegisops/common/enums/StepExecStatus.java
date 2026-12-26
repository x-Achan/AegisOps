package com.aegisops.common.enums;

public enum StepExecStatus {
    /** Write-Ahead 预写态：已生成幂等键，即将或正在调用外部系统 */
    DISPATCHING,
    /** 已确认执行成功并落库，Replay 时直接复用结果 */
    SUCCEEDED,
    /** 执行失败 */
    FAILED
}
