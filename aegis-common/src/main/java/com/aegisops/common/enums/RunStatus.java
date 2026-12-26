package com.aegisops.common.enums;

import java.util.EnumSet;
import java.util.Set;

/**
 * Durable Agent 执行状态机枚举。
 * <p>
 * 显式声明合法状态转移集合，杜绝业务代码随意修改状态造成脏状态。
 */
public enum RunStatus {

    CREATED,
    TRIAGING,
    INVESTIGATING,
    WAITING_APPROVAL,
    RESUMING,
    EXECUTING_ACTION,
    VERIFYING,
    COMPLETED,
    CANCELLED,
    FAILED;

    public Set<RunStatus> allowedNextStates() {
        return switch (this) {
            case CREATED -> EnumSet.of(TRIAGING, CANCELLED, FAILED);
            case TRIAGING -> EnumSet.of(INVESTIGATING, COMPLETED, CANCELLED, FAILED);
            case INVESTIGATING -> EnumSet.of(WAITING_APPROVAL, EXECUTING_ACTION, COMPLETED, CANCELLED, FAILED);
            case WAITING_APPROVAL -> EnumSet.of(RESUMING, CANCELLED, FAILED);
            case RESUMING -> EnumSet.of(EXECUTING_ACTION, INVESTIGATING, CANCELLED, FAILED);
            case EXECUTING_ACTION -> EnumSet.of(VERIFYING, FAILED, CANCELLED);
            case VERIFYING -> EnumSet.of(COMPLETED, FAILED);
            case COMPLETED, CANCELLED, FAILED -> EnumSet.noneOf(RunStatus.class);
        };
    }

    public boolean canTransitionTo(RunStatus target) {
        return target != null && allowedNextStates().contains(target);
    }

    public boolean isTerminal() {
        return this == COMPLETED || this == CANCELLED || this == FAILED;
    }
}
