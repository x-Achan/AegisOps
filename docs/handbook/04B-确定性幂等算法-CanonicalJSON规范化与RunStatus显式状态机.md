# 04B - 确定性幂等算法：Canonical JSON 规范化与 `RunStatus` 显式状态机

> **所属卷**：第二卷 · 自研 Agent 大脑、JDK 21 并发与安全护轨  
> **阅读难度**：★★☆☆☆（深挖 LLM 非确定性 JSON 暗坑 + RFC 8785 思想 + 有限状态机守卫）  
> **前置阅读**：[04A-Agent安全攻防-间接Prompt注入与PolicyGuard硬护轨源码拆解.md](./04A-Agent安全攻防-间接Prompt注入与PolicyGuard硬护轨源码拆解.md)

---

## 本课源码定位导航表

| 涉及文件（相对仓库根目录） | 核心类 | 关键方法 | 起止行号 |
| :--- | :--- | :--- | :---: |
| `aegis-common/src/main/java/com/aegisops/common/util/IdempotencyKeyGenerator.java` | 确定性幂等键生成器 | `generate()` / `toolCallSignature()` / `canonicalizeJson()` / `normalizeNode()` | L1–L105 |
| `aegis-common/src/main/java/com/aegisops/common/enums/RunStatus.java` | 显式有限状态机枚举 | `allowedNextStates()` / `canTransitionTo()` / `isTerminal()` | L1–L44 |
| `aegis-common/src/test/java/com/aegisops/common/util/IdempotencyKeyGeneratorTest.java` | 单元测试 | 乱序归一化、分支隔离、非法状态跳转 3 个核心断言 | L1–L38 |

---

## 一、零基础通识课：为什么传统幂等键在 AI Agent 里会彻底失效？

在《知光社区》里，做“防重复点赞 / 防重复发帖”很简单：前端按钮固定传一个 `requestId`，或者直接用 `(user_id, post_id)` 建唯一索引。

但到了 **AI Agent** 里，工具参数是由**概率采样的大语言模型（LLM）实时吐出来的 JSON 字符串**！来看两个肉眼完全等价、但字节完全不同的工具调用参数：

```json
// 第 1 次生成（崩溃前 / 第 1 轮死循环）：
{"service":"zhiguang", "version":"v2.4.1", "nested":{"b":2, "a":1}}

// 第 2 次生成（重启后 / 第 2 轮死循环）：
{"nested":{"a":1,"b":2},"version":"v2.4.1","service":"zhiguang"}
```

如果你直接拿原始字符串 `rawArgsJson` 去做 `SHA-256`：
- 第 1 次的哈希：`8e41f0c...`（包含空格，且 key 顺序是 `service -> version -> nested -> b -> a`）；
- 第 2 次的哈希：`3a99b12...`（没有空格，且 key 顺序是 `nested -> a -> b -> version -> service`）。

**哈希完全不一样！** 这会直接引发两大严重故障：
1. **死循环漏判**：模型换个字段顺序反复查同一个服务，你的 `seenSignatures` 以为是新参数，一直放行到烧干余额；
2. **高危回滚双写**：审批单与 Write-Ahead 账本算出来的幂等键对不上，下游把同一笔回滚执行两遍！

### 什么是 Canonical JSON（规范化 JSON，RFC 8785 思想）？
一句话：**把任意格式、任意缩进、任意字段顺序的 JSON，通过确定性规则“梳成完全统一的发型”**：
1. 去除所有无意义的空格和换行；
2. **递归地**把每一层 JSON Object 里的字段按 Key 的**字典序（A → Z）**重新排列；
3. JSON Array（数组）内部元素的下标顺序保留不变（因为 `[1, 2]` 和 `[2, 1]` 语义不同），但如果数组里嵌套了对象，对对象内部依然递归排序！

上面两段截然不同的 JSON 经过 Canonical 规范化后，都会变成**一模一样、逐字节相等**的标准字符串：
```json
{"nested":{"a":1,"b":2},"service":"zhiguang","version":"v2.4.1"}
```

---

## 二、完整源码逐行精读

### 2.1 确定性幂等键生成器：`IdempotencyKeyGenerator.java`（全量 105 行逐行拆解）

```java
public final class IdempotencyKeyGenerator {

    // ① 独立静态只读 ObjectMapper（线程安全），显式开启 Map 按 Key 排序序列化
    private static final ObjectMapper CANONICAL_MAPPER = new ObjectMapper()
            .configure(SerializationFeature.ORDER_MAP_ENTRIES_BY_KEYS, true);

    private IdempotencyKeyGenerator() {}

    // ② ★ 方法 A：执行幂等键（Write-Ahead 步骤表 + 人工审批表 + 下游回滚账本共用！）
    //    输入五元组：runId | stepSeq | subKey | toolName | canonicalArgs
    //    为什么 5 个字段一个都不能少？
    //    - 缺 runId   -> 不同告警任务调同一个回滚工具会撞键误去重！
    //    - 缺 stepSeq -> 同一任务里第 1 步和第 5 步查指标会撞键！
    //    - 缺 subKey  -> 阶段一并行扇出两个分支（同一 runId + 同一 stepSeq=1）会撞键！
    //    - 缺 toolName/canonicalArgs -> 无法唯一绑定具体的工具和语义参数！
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

    // ③ ★ 方法 B：死循环检测签名（PolicyGuard 专用！）
    //    注意对比方法 A：这里【故意去掉了 runId、stepSeq 和 subKey】！
    //    为什么？因为大模型在第 2 轮（stepSeq=2, id=call_1）和第 3 轮（stepSeq=3, id=call_2）重复调同一工具时，
    //    stepSeq 和 subKey 每次都是变的！只有只对 (toolName + canonicalArgs) 做哈希，才能抓出跨轮次死循环！
    public static String toolCallSignature(String toolName, String rawArgsJson) {
        return sha256Hex(safe(toolName) + "|" + canonicalizeJson(rawArgsJson));
    }

    // ④ Canonical JSON 规范化入口
    public static String canonicalizeJson(String rawJson) {
        if (rawJson == null || rawJson.isBlank()) {
            return "{}";                                 // 空参统一归一化为 "{}"
        }
        try {
            JsonNode tree = CANONICAL_MAPPER.readTree(rawJson);
            Object normalized = normalizeNode(tree);     // ★ 关键：递归转 TreeMap！
            return CANONICAL_MAPPER.writeValueAsString(normalized);
        } catch (JsonProcessingException e) {
            // 容错降级：如果某次上游传来的不是合法 JSON（如纯文本），做 trim 后退化原样参与哈希，绝不抛异常崩主流程
            return rawJson.trim();
        }
    }

    // ⑤ ★ 递归归一化核心算法（避开 Jackson 隐藏大坑！）
    //    为什么上面已经配了 ORDER_MAP_ENTRIES_BY_KEYS = true，这里还要手写 normalizeNode？
    //    真相：Jackson 的 ORDER_MAP_ENTRIES_BY_KEYS 只对 java.util.Map 生效，
    //    对 readTree() 解析出来的 ObjectNode（底层是 LinkedHashMap）默认依然按原始插入顺序输出！
    //    手写递归把每一层 ObjectNode 转成 java.util.TreeMap，就能 100% 强制任意嵌套深度全部按字典序排列！
    private static Object normalizeNode(JsonNode node) {
        if (node == null || node.isNull()) {
            return null;
        }
        if (node.isObject()) {
            Map<String, Object> sorted = new TreeMap<>(); // 红黑树天然按 String Key 自然字典序排列
            Iterator<Map.Entry<String, JsonNode>> fields = node.fields();
            while (fields.hasNext()) {
                Map.Entry<String, JsonNode> entry = fields.next();
                // 递归规范化子节点，确保 3 层、5 层嵌套对象全部有序！
                sorted.put(entry.getKey(), normalizeNode(entry.getValue()));
            }
            return sorted;
        }
        if (node.isArray()) {
            // 数组保留原始下标顺序（有序集合），但对数组里的每个元素继续递归规范化
            Object[] items = new Object[node.size()];
            for (int i = 0; i < node.size(); i++) {
                items[i] = normalizeNode(node.get(i));
            }
            return items;
        }
        if (node.isBoolean()) return node.booleanValue(); // 保留布尔原始类型（避免变成字符串 "true"）
        if (node.isNumber())  return node.numberValue();  // 保留数值原始类型（避免变成字符串 "1"）
        return node.asText();
    }

    // ⑥ SHA-256 哈希 + JDK 17+ 原生 HexFormat 转 64 位小写十六进制串（零第三方依赖、比 String.format 快数倍）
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
```

---

### 2.2 显式有限状态机守卫：`RunStatus.java`（全量 44 行逐行拆解）

很多后端代码把状态直接写成字符串常量（`"CREATED"` / `"DONE"`），任何 Service 都能随手写一句 `UPDATE run SET status = 'COMPLETED'`——并发稍微一乱，已经 `CANCELLED` 的审批单被过期线程写回 `COMPLETED`，线上对账直接炸裂！

看 `RunStatus.java` 如何把合法的有向状态图直接焊死在枚举代码里：

```java
public enum RunStatus {

    CREATED,           // 已落库，等待首次抢占租约
    TRIAGING,          // 阶段一：确定性 Workflow 并行初筛（指标 + 日志）
    INVESTIGATING,     // 阶段二：自研 ReAct 推理循环深挖根因
    WAITING_APPROVAL,  // 命中 L2 高危写工具，挂起等待人类 SRE 审批（零内存驻留）
    RESUMING,          // 人工已批准（同事务切态），等待 Worker 抢占租约唤醒
    EXECUTING_ACTION,  // 路径 B：Write-Ahead 两阶段幂等执行高危变更
    VERIFYING,         // 路径 B：变更后二次健康巡检验证效果
    COMPLETED,         // 终态：诊断完成 或 自愈验证完成
    CANCELLED,         // 终态：人工驳回 或 审批超时自动取消
    FAILED;            // 终态：超步数 / 超预算 / 死循环熔断 / 429 毒丸耗尽

    // ① 显式声明每一个状态的“合法下一步白名单集合”（采用位图优化的 EnumSet，O(1) 零内存开销）
    public Set<RunStatus> allowedNextStates() {
        return switch (this) {
            case CREATED          -> EnumSet.of(TRIAGING, CANCELLED, FAILED);
            case TRIAGING         -> EnumSet.of(INVESTIGATING, COMPLETED, CANCELLED, FAILED);
            case INVESTIGATING    -> EnumSet.of(WAITING_APPROVAL, EXECUTING_ACTION, COMPLETED, CANCELLED, FAILED);
            case WAITING_APPROVAL -> EnumSet.of(RESUMING, CANCELLED, FAILED);
            case RESUMING         -> EnumSet.of(EXECUTING_ACTION, INVESTIGATING, CANCELLED, FAILED);
            case EXECUTING_ACTION -> EnumSet.of(VERIFYING, FAILED, CANCELLED);
            case VERIFYING        -> EnumSet.of(COMPLETED, FAILED);
            // ② ★ 三大终态的后继集合严格为空！一旦进入终态，代码层永远不允许被改活！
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
```

再看它如何与数据库层形成**双保险闭环**（`AgentRunRepository.java:211-244`）：
1. **Java 内存校验**：`if (!fromStatus.canTransitionTo(toStatus)) throw new IllegalStateException(...)` —— 研发写错状态跳转代码在单测阶段直接炸红，绝不带病上线；
2. **MySQL 原子校验**：`WHERE run_id = :runId AND epoch = :expectedEpoch AND status = :fromStatus` —— 并发环境下保证数据库里的真实当前态与代码预期完全一致！

---

## 三、沙盘推演：同一调用跨崩溃重跑的幂等键对比

| 变量 | 第 1 次执行（审批落盘前） | 第 2 次执行（崩溃后重启，LLM 吐出乱序 JSON） |
| :--- | :--- | :--- |
| `runId` | `"run-a1b2c3d4e5f6"` | `"run-a1b2c3d4e5f6"` |
| `stepSeq` | `3` | `3` |
| `subKey` | `"call_rollback_2"` | `"call_rollback_2"` |
| `toolName` | `"rollback_service_release"` | `"rollback_service_release"` |
| `rawArgsJson` | `{"service":"zhiguang","targetVersion":"v2.4.1","nested":{"b":2,"a":1}}` | `{"nested":{"a":1,"b":2},"targetVersion":"v2.4.1","service":"zhiguang"}` |
| `canonicalArgs` | `{"nested":{"a":1,"b":2},"service":"zhiguang","targetVersion":"v2.4.1"}` | `{"nested":{"a":1,"b":2},"service":"zhiguang","targetVersion":"v2.4.1"}` |
| **最终 64 位 SHA-256** | **完全逐字一致！** → `approvalRepo.findByIdempotencyKey()` 精准复用，`TargetFaultRegistry` 精准去重！ |

---

## 四、小白看源码必卡 5 问（FAQ）

1. **Q：为什么选 `SHA-256`（64 位十六进制），不用 `MD5`（32 位）或者直接把 `payload` 明文当数据库主键？**  
   **A**：① `payload` 里包含完整的 `canonicalArgs`（比如 572 字的回滚理由），直接拿明文建 MySQL `UNIQUE` 索引很容易超过 InnoDB 单索引长度上限（3072 字节），且长字符串索引 B+ 树分裂严重、查得慢；② `SHA-256` 固定 64 字符定长（`VARCHAR(128)` 轻松存下）且抗碰撞性远强于已不推荐使用的 MD5。

2. **Q：`EnumSet.of(...)` 比普通的 `Set.of(...)` 好在哪里？**  
   **A**：`EnumSet` 是 Java 专门为枚举设计的位掩码集合（底层仅用一个 64 位 `long` 的二进制位表示枚举项存不存在！）。判断 `contains(target)` 只是一次极快的位运算，零哈希计算、几乎零内存开销。

3. **Q：为什么 `IdempotencyKeyGenerator` 放在 `aegis-common` 模块，而不是 `aegis-runtime`？**  
   **A**：因为它是**纯 Java 21 无状态算法工具**（只依赖 Jackson），不依赖 Spring、不依赖 MySQL、不依赖 Redis！放在 `aegis-common` 里，未来如果 `aegis-mcp-target` 或外部业务系统也想独立验算幂等键，直接复用同一份确定性算法，保证全链路口径 100% 统一。

4. **Q：如果工具参数里包含浮点数 `1.0` 和整数 `1`，`normalizeNode` 算出来的哈希会一样吗？**  
   **A**：在当前实现中，`node.numberValue()` 对 `1.0` 返回 `Double(1.0)` 序列化为 `"1.0"`，对 `1` 返回 `Integer(1)` 序列化为 `"1"`，哈希会不同（见下方 `⚠️ 当前短板`）。但在运维工具参数（服务名、版本号、ID、整数 limit）场景中几乎全为字符串和整数，不受影响。

5. **Q：为什么 `RunStatus.INVESTIGATING` 的合法后继里除了 `WAITING_APPROVAL` 还有 `EXECUTING_ACTION`？**  
   **A**：为未来扩展 `L1_LOW_WRITE`（低风险可逆写操作：无需人工审批挂起，直接从调查态进入执行态并走 Write-Ahead 幂等账本）提前预留了合法状态边，体现状态机设计的前瞻性。

---

## 五、IDEA 逐行 Debug 作业 + 面试升华

### 动手 Debug 实操（2 秒秒跑验证）
1. 打开 `IdempotencyKeyGeneratorTest.java`，在 `IdempotencyKeyGenerator.java:63`（`if (node.isObject())`）打断点；
2. Debug 运行 `shouldProduceIdenticalKeyRegardlessOfJsonKeyOrder()`；
3. 单步观察 `k1` 和 `k2` 两组完全乱序且带嵌套对象的 JSON 如何一步步被递归转成 `TreeMap`，最终在控制台/Watch 里对比 `k1.equals(k2) == true` 且 `k1.length() == 64`！

### ⚠️ 当前短板
- 未覆盖完整 RFC 8785 对极端数值格式（如 `1.0` vs `1`、`1e2` vs `100`）与 Unicode 代理对转义的规范化。

### 📌 生产延伸
- 若需跨多语言（Go / Python / Java）严格对齐 RFC 8785（JCS, JSON Canonicalization Scheme），可直接引入标准 JCS 库（如 `io.github.erdtman:java-json-canonicalization`）替换手写 `canonicalizeJson`。

### 💬 一句话面试话术
> **“大模型生成的工具参数 JSON 字段顺序是非确定的，我们参考 RFC 8785 思想手写了递归 `TreeMap` 规范化算法（绕开了 Jackson `ORDER_MAP_ENTRIES_BY_KEYS` 对 `ObjectNode` 不排序的暗坑），基于 `(runId, stepSeq, subKey, toolName, canonicalArgs)` 五元组算 64 位 SHA-256 支撑跨崩溃幂等，同时去掉 `stepSeq` 算二元组签名做死循环即时熔断；再配合 `RunStatus` 的 `EnumSet` 显式状态图与 SQL 条件双保险，杜绝非法状态跃迁。”**
