package com.aegisops.runtime.tool;

import org.springframework.ai.tool.ToolCallback;

import java.util.List;

/**
 * 工具发现与执行抽象，解耦核心 Agent Runtime 与具体底层传输协议（MCP / 本地工具 / Sandbox）。
 */
public interface ToolInvoker {

    List<ToolCallback> listAvailableTools();

    String invoke(String toolName, String argumentsJson);
}
