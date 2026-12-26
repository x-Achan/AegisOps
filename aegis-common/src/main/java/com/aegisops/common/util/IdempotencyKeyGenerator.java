package com.aegisops.common.util;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HexFormat;
import java.util.Iterator;
import java.util.Map;
import java.util.TreeMap;

/**
 * 确定性幂等键生成器。
 * <p>
 * 关键工程细节：LLM 输出的 JSON 参数字段顺序是不确定的（如 {"a":1,"b":2} 与 {"b":2,"a":1}）。
 * 本工具在计算 SHA-256 前先对 JSON 递归做键字典序规范化（Canonical JSON），
 * 确保语义等价的调用在崩溃恢复 Replay 或死循环检测时始终产生完全一致的指纹。
 */
public final class IdempotencyKeyGenerator {

    private static final ObjectMapper CANONICAL_MAPPER = new ObjectMapper()
            .configure(SerializationFeature.ORDER_MAP_ENTRIES_BY_KEYS, true);

    private IdempotencyKeyGenerator() {
    }

    public static String generate(String runId, int stepSeq, String subKey, String toolName, String rawArgsJson) {
        String canonicalArgs = canonicalizeJson(rawArgsJson);
        String payload = String.join("|",
                safe(runId),
                String.valueOf(stepSeq),
                safe(subKey),
                safe(toolName),
                canonicalArgs
        );
        return sha256Hex(payload);
    }

    /**
     * 用于死循环检测的调用签名（不含 stepSeq，只比较工具名 + 规范化参数）。
     */
    public static String toolCallSignature(String toolName, String rawArgsJson) {
        return sha256Hex(safe(toolName) + "|" + canonicalizeJson(rawArgsJson));
    }

    public static String canonicalizeJson(String rawJson) {
        if (rawJson == null || rawJson.isBlank()) {
            return "{}";
        }
        try {
            JsonNode tree = CANONICAL_MAPPER.readTree(rawJson);
            Object normalized = normalizeNode(tree);
            return CANONICAL_MAPPER.writeValueAsString(normalized);
        } catch (JsonProcessingException e) {
            return rawJson.trim();
        }
    }

    private static Object normalizeNode(JsonNode node) {
        if (node == null || node.isNull()) {
            return null;
        }
        if (node.isObject()) {
            Map<String, Object> sorted = new TreeMap<>();
            Iterator<Map.Entry<String, JsonNode>> fields = node.fields();
            while (fields.hasNext()) {
                Map.Entry<String, JsonNode> entry = fields.next();
                sorted.put(entry.getKey(), normalizeNode(entry.getValue()));
            }
            return sorted;
        }
        if (node.isArray()) {
            Object[] items = new Object[node.size()];
            for (int i = 0; i < node.size(); i++) {
                items[i] = normalizeNode(node.get(i));
            }
            return items;
        }
        if (node.isBoolean()) {
            return node.booleanValue();
        }
        if (node.isNumber()) {
            return node.numberValue();
        }
        return node.asText();
    }

    private static String sha256Hex(String input) {
        try {
            MessageDigest digest = MessageDigest.getInstance("SHA-256");
            byte[] hash = digest.digest(input.getBytes(StandardCharsets.UTF_8));
            return HexFormat.of().formatHex(hash);
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("SHA-256 not available", e);
        }
    }

    private static String safe(String value) {
        return value == null ? "" : value.trim();
    }
}
