package com.aegisops.runtime.tool;

import org.springframework.ai.tool.ToolCallback;
import org.springframework.ai.tool.ToolCallbackProvider;
import org.springframework.stereotype.Component;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Optional;

/**
 * 基于 Spring AI 1.1 MCP Client（Streamable HTTP）的工具调用器。
 * <p>
 * 负责：
 * 1. 动态拉取远端 MCP Server 暴露的工具 Schema（供组装给大模型）；
 * 2. 在自研 Runtime 校验通过 PolicyGuard 后，执行单次受控工具调用。
 */
@Component
public class McpToolInvoker implements ToolInvoker {

    private final List<ToolCallbackProvider> callbackProviders;

    public McpToolInvoker(List<ToolCallbackProvider> callbackProviders) {
        this.callbackProviders = callbackProviders != null ? callbackProviders : List.of();
    }

    @Override
    public List<ToolCallback> listAvailableTools() {
        List<ToolCallback> result = new ArrayList<>();
        for (ToolCallbackProvider provider : callbackProviders) {
            ToolCallback[] callbacks = provider.getToolCallbacks();
            if (callbacks != null) {
                result.addAll(Arrays.asList(callbacks));
            }
        }
        return result;
    }

    @Override
    public String invoke(String toolName, String argumentsJson) {
        ToolCallback callback = findCallback(toolName)
                .orElseThrow(() -> new IllegalArgumentException("MCP tool not found: " + toolName));
        String safeArgs = (argumentsJson == null || argumentsJson.isBlank()) ? "{}" : argumentsJson;
        return callback.call(safeArgs);
    }

    private Optional<ToolCallback> findCallback(String requestedName) {
        List<ToolCallback> tools = listAvailableTools();
        // 1. 优先精确匹配
        for (ToolCallback cb : tools) {
            String defName = cb.getToolDefinition().name();
            if (defName.equals(requestedName)) {
                return Optional.of(cb);
            }
        }
        // 2. 兼容 MCP Client 带命名空间前缀（如 zhiguangTarget_query_redis_diagnostics）
        for (ToolCallback cb : tools) {
            String defName = cb.getToolDefinition().name();
            if (defName.endsWith("_" + requestedName) || requestedName.endsWith("_" + defName)) {
                return Optional.of(cb);
            }
        }
        return Optional.empty();
    }
}
