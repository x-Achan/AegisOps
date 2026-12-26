package com.aegisops.runtime.guard;

import com.aegisops.common.enums.ToolRiskLevel;
import com.aegisops.common.util.IdempotencyKeyGenerator;
import org.springframework.stereotype.Component;

import java.util.Set;

/**
 * 独立于 LLM 的代码级安全护轨（Policy Guard）。
 * <p>
 * 负责三道刚性防线：
 * 1. L2_HIGH_WRITE 高危写动作无条件拦截并转入 WAITING_APPROVAL（彻底阻断间接 Prompt 注入越权）；
 * 2. 基于 Canonical JSON 签名的死循环熔断器（同一工具+等价参数重复请求直接切断）；
 * 3. 单任务 Token 预算硬熔断。
 */
@Component
public class PolicyGuard {

    public enum DecisionType {
        ALLOW,
        REQUIRE_APPROVAL,
        LOOP_DETECTED
    }

    public record EvaluationResult(
            DecisionType decision,
            ToolRiskLevel riskLevel,
            String signature,
            String message
    ) {
    }

    private final ToolRiskRegistry riskRegistry;

    public PolicyGuard(ToolRiskRegistry riskRegistry) {
        this.riskRegistry = riskRegistry;
    }

    public EvaluationResult evaluateToolCall(String toolName, String argumentsJson, Set<String> seenSignatures) {
        ToolRiskLevel riskLevel = riskRegistry.resolveRiskLevel(toolName);
        String signature = IdempotencyKeyGenerator.toolCallSignature(toolName, argumentsJson);

        if (riskLevel == ToolRiskLevel.L2_HIGH_WRITE) {
            return new EvaluationResult(
                    DecisionType.REQUIRE_APPROVAL,
                    riskLevel,
                    signature,
                    "High-risk write tool [" + toolName + "] intercepted by PolicyGuard; requires human approval."
            );
        }

        if (!seenSignatures.add(signature)) {
            return new EvaluationResult(
                    DecisionType.LOOP_DETECTED,
                    riskLevel,
                    signature,
                    "Duplicate tool call detected for [" + toolName + "] with equivalent canonical arguments."
            );
        }

        return new EvaluationResult(DecisionType.ALLOW, riskLevel, signature, "Allowed");
    }

    public boolean isBudgetExceeded(int totalTokensUsed, int tokenBudget) {
        return totalTokensUsed >= tokenBudget;
    }
}
