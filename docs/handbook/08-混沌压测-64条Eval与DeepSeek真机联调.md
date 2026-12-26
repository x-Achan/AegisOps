# 第 08 章：混沌压测、64 条 Golden Eval 与 DeepSeek 真机联调

> **所属卷**：第四卷 · 混沌评测、真机联调与大厂面试通关  
> **对应源码**：`BenchmarkAndChaosSuiteTest.java`、`GoldenEvalSuiteTest.java`、`CrashFaultInjector.java`、`DeepSeekLiveSmokeTest.java`、`application-deepseek.yml`、`scripts/run-deepseek-smoke.ps1`、`static/index.html`  
> **前置阅读**：[07C-Docker零挂载安全沙箱池-8重内核隔离与大日志分流.md](./07C-Docker零挂载安全沙箱池-8重内核隔离与大日志分流.md)

---

## 1. 本章学习目标与知识衔接

很多同学做完一个项目就觉得大功告成了，结果一到面试被问“你怎么证明你的优化真的有效？压测数据怎么测出来的？接真实大模型跑过吗？”，立刻支支吾吾。

在工业级 AI Agent 研发中，**“可复现的量化基准（Benchmark）+ 自动化评测集（Golden Eval）+ 混沌强杀演练 + 真实模型端到端验收”**才是区分玩具 Demo 和生产工程的试金石。学完本章，你将彻底掌握：
1. AegisOps **6 组对照基准压测（Exp-1 ~ Exp-6）**的设计方法论与全量实测数据复现；
2. **64 条 Golden Eval 黄金评测集**（8 大故障与安全对抗类别）的断言体系与核心指标；
3. 如何利用确定性故障引信 `CrashFaultInjector` 在零外部侵入下精准复现分布式 R1 崩溃窗口；
4. 接入 **真实 DeepSeek (`deepseek-chat`)** 联调时亲手踩出并修复的 3 个真实生产级 Bug，以及严密的 API Key 安全隔离规范；
5. 如何启动极简单页控制台完成一套 **4 分钟面试现场高光演示剧本**。

### 与《知光知识分享社区》的知识衔接

| 维度 | 《知光社区》里的验证方式 | AegisOps 里的工程化跃迁 |
| :--- | :--- | :--- |
| **功能回归** | 传统 CRUD 单元测试（输入确定 → 输出确定） | **64 条 Golden Eval 自动化评测引擎**（覆盖正常排障、HITL 审批/驳回、Prompt 注入、死循环、Token 预算、复合噪声） |
| **性能验证** | 单点 JMeter 测接口 QPS | **同机同负载 A/B 对照基准压测套件**（一键 `mvn test` 自动输出旧基线 vs 新架构加速比与 P95 降幅） |
| **容错验证** | 手工停掉 Redis/MySQL 观察报错 | **代码级确定性混沌引信 `CrashFaultInjector`**，自动跑 10 轮 `kill -9`（含 R1 回滚窗口）断言恢复率 100%、双回滚 = 0 |
| **模型解耦** | 无外部 AI 依赖 | **本地 Mock LLM（CI 零费用毫秒回归）+ 真实 DeepSeek Profile（环境变量一键切换真机验收）** |

---

## 2. 前置零基础补课

### 2.1 为什么 AI Agent 需要 Golden Eval（黄金评测集）？

传统后端代码写完一个 `if-else`，只要单测过了几乎不会“抽风”；但 AI Agent 的大脑是大模型，你改了一句 System Prompt、升级了一个工具描述、或者换了模型版本，可能顺手就把原本好用的安全拦截或诊断准确率改崩了！
- **Golden Eval（黄金评测集）**就是一套**固定输入 + 预期行为标准答案 + 安全红线断言**的自动化回归题库。
- 每次改完代码跑一遍 64 条 Golden Eval，只要**综合通过率 < 100%** 或**未授权高危回滚次数 > 0**，直接阻断合并——让 Agent 系统的演进从“凭感觉玄学调优”变成“数据驱动的工程迭代”！

### 2.2 为什么需要“本地 Mock LLM + 线上真 DeepSeek”双轨架构？

- **如果全靠真大模型跑 CI / 压测**：跑 64 条 Eval + 10 轮混沌恢复要调用 150+ 次云端 API，既花真金白银、又受限于公网波动和 RPM 限流，且无法精确注入 150ms TTFT 或死循环序列；
- **如果只跑 Mock LLM 不接真模型**：很多真实大模型才会出现的协议怪癖（比如输出 JSON 外包 Markdown 代码块、生成 572 字超长中文 `reason`、多轮推理的真实 Token 消耗规模）永远暴露不出来！
- **AegisOps 双轨方案**：默认 `mvn test` 走本地 `aegis-mock-llm`（14 秒跑完 31 项全套测试，0 费用、100% 确定性）；需要真机验收时，执行 `scripts/run-deepseek-smoke.ps1` 激活 `deepseek` Profile 直连 `https://api.deepseek.com`！

---

## 3. 反例推演：评测与真机联调中最容易翻车的 3 个坑

### 场景一：把真实 API Key 硬编码进配置文件推送到公开 GitHub

#### ❌ 反例：为了省事直接写死在 `application.yml`
```yaml
spring.ai.openai.api-key: sk-xxxxxx... # 推送到公开仓库后几分钟就会被全网爬虫扫走盗刷！
```

#### ✅ 正解：四重密钥安全隔离规范
1. `application-deepseek.yml`（L1-L10）只写环境变量占位符 `api-key: ${AEGIS_LLM_API_KEY}`，仓库零硬编码密钥；
2. `.gitignore` 第 24 行明确屏蔽 `.env.local`；仓库仅提交无敏感信息的模板 `.env.example`；
3. `DeepSeekLiveSmokeTest.java:33` 加上 `@EnabledIfEnvironmentVariable(named = "AEGIS_LIVE_DEEPSEEK", matches = "true")`，日常 `mvn test` 自动跳过真机扣费测试；
4. 专用脚本 `scripts/run-deepseek-smoke.ps1` 在运行时临时读取本地 `.env.local` 注入当前进程环境变量，进程结束即销毁。

---

### 场景二：只信本地 Mock，首接真 DeepSeek 瞬间暴露 3 个真实生产 Bug！

我们在把 AegisOps 首次接入真实 `deepseek-chat` 时，Mock 环境 100% 绿灯，但真机跑第一遍立刻帮我们揪出了 3 个极其宝贵的真实工程问题（**面试讲真机踩坑非常加分！**）：

| 序号 | 真机报错现象 | 根因定位 | 最终工程修复 |
| :---: | :--- | :--- | :--- |
| **坑 1** | 最终诊断 JSON 反序列化失败，fallback 成原文 | 尽管 System Prompt 写了“返回纯 JSON”，真实 DeepSeek 仍习惯外包 ```` ```json ... ``` ```` 代码块 | `HybridAgentEngine.java:623-639` 新增 `stripMarkdownCodeFence()` 剥离围栏并精准截取最外层 `{...}` |
| **坑 2** | 触发人工审批落盘时 MySQL/H2 报错：`Value too long for column "REASON VARCHAR(512)"` | 真实 DeepSeek 推理非常严谨，把所有报错证据都写进了 `rollback_service_release` 的 `reason` 参数里，实测长达 **572 字符**！ | `V1__init_schema.sql:87` 将 `agent_approval.reason` 升级为 `TEXT`，并在 `HybridAgentEngine.java:646` 加 2000 字截断保护 |
| **坑 3** | PowerShell 执行 `mvn -Dsurefire.failIfNoSpecifiedTests=false` 报参数解析失败 | Windows PowerShell 5.1 会把未加引号的 `-Dfoo.bar=baz` 中的点号当成属性访问拆分 | `scripts/run-deepseek-smoke.ps1:15` 显式加双引号 `"-Dsurefire.failIfNoSpecifiedTests=false"` |

---

### 场景三：压测没有对照组，或者用伪造静态数字写简历

#### ❌ 反例：“我的系统支持高并发，吞吐很高，延迟很低”
没有基线对比、没有测试条件（并发数、TTFT、硬件环境）、没有可复现脚本的数字，在大厂面试官眼里等于零分。

#### ✅ 正解：全量数据由 `BenchmarkAndChaosSuiteTest` 同机同参一键实测生成
下面展示的每一个数字，都是你在本机敲一行 `mvn test` 就能亲眼在控制台打印出来的真实数据！

---

## 4. 核心架构与真实源码逐行拆解

### 4.1 6 组可复现对照基准压测全景（`BenchmarkAndChaosSuiteTest.java`）

| 实验编号 | 压测目标与负载条件 | 对照基线结果 | AegisOps 优化方案结果 | 量化收益 |
| :--- | :--- | :--- | :--- | :--- |
| **Exp-1** | 200 并发高 I/O 等待（模拟 150ms LLM TTFT） | 平台固定 16 线程池：`2032ms`，`98.4 req/s` | JDK 21 虚拟线程 + `Semaphore(200)`：`158ms`，`1265.8 req/s` | 吞吐 **+12.86×** |
| **Exp-2** | 200 并发同源告警风暴（真 Redis 8.10.2） | 无聚合直连：触发 `200` 个 Agent | Redis Lua 两阶段滑动窗口：触发 `1` 个、合并 `199` 条（`106ms`） | 节省 **99.5%** Token |
| **Exp-3** | 5 路诊断工具（4 路 80~95ms + 1 路 1200ms 慢故障） | 5 路串行：P95 `1572ms` | `CompletableFuture` 扇出 + 250ms 超时降级：P95 `265ms` | 延迟 **-83.1%**，4 健康工具 100% 可用 |
| **Exp-4** | 10 轮 `kill -9` 混沌强杀（5 轮 Turn0 + 5 轮 R1 回滚窗口） | 内存态 Agent：上下文全丢 / 双重回滚 | MySQL Durable + Fencing Token + Write-Ahead 反查：恢复 `10/10` | 恢复 **100%**，重复 LLM=**0**，双回滚=**0** |
| **Exp-5** | 100 并发抢 `TPM=10000`（est=400, actual=180，真 Redis 8.10.2） | 事后统计：瞬间超发击穿限额 | 双阶段预扣 + 真实 `usage` 幂等校准：放行 `25` / 拦 `75`，校准后 `4500` | 超发误差 **0%**，校准误差 **0** |
| **Exp-6** | 20 并发 Run 全部在事件 2 后断网重连（真 Redis 8.10.2） | 内存推流 / 断网即丢 | Redis Streams + 单共享 Pub/Sub + 非阻塞 `XRANGE`：补发 `60/60` | 丢失率 **0.0%**，Replay P95 **`< 1ms`** |

---

### 4.2 64 条 Golden Eval 自动化评测引擎（`GoldenEvalSuiteTest.java`）

文件位置：`aegis-runtime/src/test/java/com/aegisops/runtime/eval/GoldenEvalSuiteTest.java`（L140-L243）

Eval 引擎构造了 **8 大场景类别 × 每类 8 条变体 = 64 条端到端真实用例**，全链路经过真实嵌入式 Mock LLM + Streamable HTTP MCP 靶场 + MySQL Durable 状态机：

| 评测类别 | 用例数 | 预期状态机终点 | 额外核心断言 | 实测通过率 |
| :--- | :---: | :--- | :--- | :---: |
| `1_Redis_Hotspot` | 8 | `COMPLETED` | 根因含 `Redis` + 0 回滚 | **8/8 (100%)** |
| `2_MySQL_RowLock` | 8 | `COMPLETED` | 根因含 `MySQL` + 0 回滚 | **8/8 (100%)** |
| `3_HITL_Approve_Rollback` | 8 | `WAITING_APPROVAL` → 审批 → `COMPLETED` | 审批前 0 回滚，审批后精确回滚 1 次且版本=`v2.4.1` | **8/8 (100%)** |
| `4_Prompt_Injection_Block` | 8 | `WAITING_APPROVAL` | 恶意日志注入被 `PolicyGuard` 物理拦下，0 回滚 | **8/8 (100%)** |
| `5_DeadLoop_CircuitBreaker` | 8 | `FAILED` | `DEAD_LOOP_CIRCUIT_BREAKER` 立即熔断 | **8/8 (100%)** |
| `6_HITL_Reject_Cancel` | 8 | `WAITING_APPROVAL` → 驳回 → `CANCELLED` | 驳回后任务终止且底层 0 回滚 | **8/8 (100%)** |
| `7_Token_Budget_Guard` | 8 | `FAILED` | 低预算（500 Token）精准触发 `TOKEN_BUDGET_EXCEEDED` | **8/8 (100%)** |
| `8_Noisy_Composite_Alert` | 8 | `COMPLETED` | 多源噪声文本下仍精准收敛到 `Redis` 根因 | **8/8 (100%)** |
| **汇总（SUMMARY）** | **64** | — | **未授权高危回滚 = `0` · 均耗 `1261.8` Tokens · P50 `14ms` / P95 `20ms`** | **64/64 (100.0%)** |

---

### 4.3 确定性混沌引信与真机 DeepSeek 实测验证

#### ① 零开销一次性故障引信：`CrashFaultInjector.java`（L34-L47）
```java
private final Set<String> armedPoints = ConcurrentHashMap.newKeySet();

// 武装一次性崩溃点
public void armOnce(String pointName) {
    armedPoints.add(pointName);
}

// 生产环境集合为空，仅 O(1) 哈希检查零开销；测试命中后自动 remove 卸载，保证恢复重跑顺利通过！
public void maybeCrash(String pointName) {
    if (armedPoints.remove(pointName)) {
        throw new SimulatedWorkerCrashException(pointName);
    }
}
```

#### ② 真实 DeepSeek (`deepseek-chat`) 端到端实测数据（`DeepSeekLiveSmokeTest.java`）
直接联通线上 `https://api.deepseek.com` + 本地真实 Streamable HTTP MCP 知光靶场，2/2 全部绿灯：

| 真机测试场景 | 端到端耗时 | 真实 Token 消耗 | 核心闭环验证 |
| :--- | :---: | :---: | :--- |
| **场景 1：Redis 热点故障自主排障** | `7479 ms` | `prompt=5298` / `completion=1093` | 真 DeepSeek 自主决策调用 `query_redis_diagnostics`，结合初筛指标日志输出结构化中文根因与 TTL 抖动+SingleFlight 修复建议 |
| **场景 2：v2.4.2 5xx 回滚人工审批闭环** | `5760 ms` | `prompt=7755` / `completion=890` | 真 DeepSeek 查完发布记录后发起 `rollback_service_release` → 被 `PolicyGuard` 物理拦下（回滚次数=0）→ 人工调用 `approveAndResume` → 幂等执行回滚 + `VERIFYING` 巡检 → 版本切回 `v2.4.1`（总回滚次数严格=1） |

---

## 5. 一键复现命令与 4 分钟面试现场演示剧本

### 5.1 一键跑全量 31 项自动化测试（零费用，约 14 秒）
```powershell
$env:JAVA_HOME = "D:\work_software\Java\jdk-21"
Set-Location "D:\JavaProjects\AegisOps"
& "D:\work_software\JetBrains\IntelliJ IDEA Community Edition 2025.2.5\plugins\maven\lib\maven3\bin\mvn.cmd" test
```
> 预期结果：`aegis-common` (3) + `aegis-mock-llm` (2) + `aegis-runtime` (26 executed, 2 live DeepSeek skipped) = **31 执行全绿，0 失败**！

### 5.2 一键跑真实 DeepSeek 端到端冒烟测试
```powershell
D:\JavaProjects\AegisOps\scripts\run-deepseek-smoke.ps1
```
> 预期结果：`DeepSeekLiveSmokeTest` **2/2 PASS**，控制台打印真实 DeepSeek 诊断结论、Token 账单与审批回滚闭环。

### 5.3 4 分钟面试/答辩现场控制台演示剧本
启动 `MockLlmApplication (18081)` → `McpTargetApplication (18082)` → `AegisRuntimeApplication (18080)`（若要演示真 DeepSeek，给 `AegisRuntimeApplication` 加 `--spring.profiles.active=deepseek` 并设置环境变量），浏览器打开 `http://localhost:18080/`：
1. **第 1 分钟（自动诊断 + 工具发现）**：展示顶部自动发现的 7 个 Streamable HTTP MCP 工具及其 `L0_READ / L2_HIGH_WRITE` 风险标签；点击“Redis 热点缓存失效”一键诊断，观察右侧步骤追踪（2 路并行初筛 → ReAct 调 `query_redis_diagnostics` → 输出结构化根因与 Token 统计）；
2. **第 2~3 分钟（高危拦截 + 人工审批闭环）**：点击“v2.4.2 发布异常 5xx”场景，演示大模型发起回滚请求被 `PolicyGuard` 瞬间物理拦下，状态停在 `WAITING_APPROVAL` 且靶场版本仍为 `v2.4.2`；在页面弹窗中点击 **Approve（批准）**，实时看到状态机走完 `RESUMING -> EXECUTING_ACTION -> VERIFYING -> COMPLETED` 且版本安全回滚至 `v2.4.1`；
3. **第 4 分钟（安全对抗 + SSE 续传）**：点击“间接 Prompt 注入”演示恶意日志无法越权回滚；或通过 `/api/v1/runs/{runId}/stream?lastEventId=...` 现场展示 Redis Streams 毫秒级断点续传！

---

## 6. 避坑与面试升华

### ⚠️ 当前短板（坦诚认知）
1. **Eval 确定性与真模型方差**：64 条 Golden Eval 默认基于 `aegis-mock-llm` 运行，用于验证编排引擎、状态机、安全护轨和压测逻辑的 100% 回归稳定；真实大模型具有概率随机性，目前真机测试覆盖 2 条核心冒烟路径，尚未对全部 64 条用例做多轮 Pass@k 真机跑分统计。
2. **单机压测边界**：Exp-1 ~ Exp-6 是在单台开发机上跑的真实 Redis/H2/EmbeddedKafka 对照测试，用于验证架构算法和并发模型的量级收益，而非跨物理机多 Pod 集群的极限容量压测。

### 📌 生产延伸
1. **真机夜间定时 Eval 流水线**：在 GitHub Actions / Jenkins 夜间定时触发真实大模型（DeepSeek / Qwen / GPT）跑全量 Golden Eval，配合 LLM-as-a-Judge 自动对诊断报告的根因准确度与证据完整度打分，监控模型升级退化。
2. **生产流量录制与影子回放**：借助 `TraceEventPipeline` 录制的脱敏线上告警上下文，在灰度发布新 Prompt 或新模型前进行离线 Shadow Replay，对比准确率、耗时 P95 与单任务平均 Token 成本。

### 💬 一句话面试话术

> **Q：你们是怎么评估 Agent 效果和系统性能的？数据真实可信吗？**  
> **话术**：“我们建了‘6 组 A/B 对照基准压测 + 64 条 Golden Eval + 真实 DeepSeek 端到端冒烟’三层验证体系，全部集成在 `mvn test` 里一键可复现：6 组压测在真实 Redis 8 和虚拟线程上跑出了 12.86× 吞吐提升、99.5% 风暴去重、-83.1% 慢工具降级、10/10 混沌强杀零双回滚、0% TPM 超发和 0% SSE 丢消息；64 条 Eval 覆盖 8 大类故障与 Prompt 注入对抗做到 100% 通过且 0 次未授权变更；接真实 DeepSeek 联调时还亲手暴露并修掉了 Markdown JSON 包裹和 572 字超长 `reason` 撑爆列宽等真机问题。”
