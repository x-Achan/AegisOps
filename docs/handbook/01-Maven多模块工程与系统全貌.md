# 01 - Maven 多模块工程与系统全貌

## 一、本章学习目标与知识衔接

* **你已有的基础**：熟悉单个 Spring Boot 项目（一个 `pom.xml` + 一个 `src/main/java` + 一个 `Application` 启动类）。
* **本章要彻底吃透的新知识**：
  1. Maven 多模块聚合工程（Parent POM + Sub-modules + BOM）的底层构建原理；
  2. 为什么大厂生产项目宁可拆分模块，也不把所有代码塞进同一个 `src`；
  3. 真实踩坑复盘：**Spring Boot Fat JAR 无法被下游模块依赖**怎么用 `<classifier>exec</classifier>` 解决；
  4. 建立 AegisOps **五层架构全景图** 与请求流转心智模型。

---

## 二、前置零基础补课：Maven 父子工程到底是怎么工作的？

你可以把传统单模块工程想象成**“一间大开间公寓”**（卧室、厨房、卫生间全在一间屋子里），而 Maven 多模块工程是**“一栋带物业总管的写字楼”**：

```text
D:\JavaProjects\AegisOps\           <-- 物业总管（父工程 pom.xml，packaging = pom，不写任何业务代码）
├── pom.xml                         <-- 统一声明所有楼层共用的版本号、BOM、编译插件
├── aegis-common/                   <-- 1楼【公共工具库】（无 main 启动类，只打成普通 JAR 供别人调用）
├── aegis-mock-llm/                 <-- 2楼【独立进程 18081】：大模型替身服务
├── aegis-mcp-target/               <-- 3楼【独立进程 18082】：业务靶场 MCP 服务端
└── aegis-runtime/                  <-- 4楼【独立进程 18080】：核心 Agent 运行时引擎（我们的主角）
```

### 两个容易混淆的 Maven 核心概念（30 秒搞懂）
1. **`<modules>`（聚合，Aggregation）**：写在父 `pom.xml` 里，告诉 Maven“当我对根目录执行 `mvn test` 时，请自动按依赖先后顺序帮我一起编译、测试下面这 4 个子模块”。
2. **`<dependencyManagement>`（依赖管理，不是直接引入！）**：
   * 写在父 `pom.xml` 的 `<dependencyManagement>` 里的依赖，**并不会**自动下载到所有子模块里！它只是**锁定版本号的清单**。
   * 只有当某个子模块（比如 `aegis-runtime/pom.xml`）在自己的 `<dependencies>` 里明确写了 `<artifactId>spring-ai-starter-model-openai</artifactId>`（此时不用再写 `<version>`），Maven 才会去父工程的清单里查版本并真正引入。
   * **`<scope>import</scope>` + `<type>pom</type>`（BOM 物料清单）**：像 Spring AI 包含几十个子包，手动对齐版本号极易冲突。引入 `spring-ai-bom:1.1.2` 就相当于一次性导入了官方验证过互相兼容的整套版本清单。

---

## 三、反例推演：为什么不把 AegisOps 全写在一个 `src` 里？

很多同学一开始会疑惑：“我就在一个 `src` 下建 4 个 package（`common`、`mockllm`、`mcptarget`、`runtime`）不行吗？省得建那么多 `pom.xml`！”

来看看**单模块单 `src` 在本项目里会直接撞死的 3 个真实灾难**：

```text
❌ 灾难 1：Spring Boot 自动装配“打架”
   如果你把 MCP Server、MCP Client、OpenAI、MySQL、Redis、Kafka 全放进一个 pom.xml：
   · 想单独启动一个轻量 Mock LLM 服务做压测？它一启动就疯狂报错连不上 MySQL/Redis/Kafka！
   · MCP Server 和 MCP Client 都在同一个进程里，本地压测与网络超时演练完全失真。

❌ 灾难 2：架构边界沦为“君子协定”
   单模块下，所有 package 在同一个编译类路径里。
   写着写着你顺手在 HybridAgentEngine 里 @Autowired 了靶场的 TargetFaultRegistry，
   直接调内存方法查数据——表面叫“MCP 远程接入”，底层其实是“假分布式本地方法调用”，面试官看一眼代码直接淘汰。

❌ 灾难 3：无法模拟真实进程强杀（kill -9）与多实例集群
   在 Phase 2/3 中，我们需要验证“把 Agent 引擎进程强杀，靶场服务和 Mock LLM 依然存活”，
   以及“同时启动两个 aegis-runtime 实例（18080 和 18089）验证跨实例 SSE 续传与分布式租约”。
   单模块打出来的单个 JAR 根本无法隔离这些独立角色。
```

**✅ 多模块物理隔离带来的红利**：
查看 `aegis-runtime/pom.xml`，它在 `<scope>compile</scope>` 正式编译范围内**只依赖 `aegis-common`**，完全看不到 `aegis-mcp-target` 和 `aegis-mock-llm` 的任何类！编译器强迫 `aegis-runtime` 只能通过**标准网络协议（HTTP / Streamable HTTP MCP）**和另外两个进程对话。

---

## 四、核心源码逐行拆解

### 1. 父工程 `pom.xml` 的三个关键设计点
打开根目录 `pom.xml`，重点看三段配置：

```xml
<!-- ① 聚合声明：Maven 会自动计算拓扑序，先编 aegis-common，最后编 aegis-runtime -->
<modules>
    <module>aegis-common</module>
    <module>aegis-mock-llm</module>
    <module>aegis-mcp-target</module>
    <module>aegis-runtime</module>
</modules>

<!-- ② 锁定核心版本：JDK 21 + Spring Boot 3.4.5 + Spring AI 1.1.2 -->
<properties>
    <java.version>21</java.version>
    <spring-ai.version>1.1.2</spring-ai.version>
</properties>

<!-- ③ 编译期保留方法参数名（极易漏掉的坑！） -->
<plugin>
    <groupId>org.apache.maven.plugins</groupId>
    <artifactId>maven-compiler-plugin</artifactId>
    <configuration>
        <release>21</release>
        <parameters>true</parameters> <!-- ★ 关键！Spring MVC @PathVariable 和 Spring AI @Tool 生成 JSON Schema 都需要读取真实参数名 -->
    </configuration>
</plugin>
```

> **为什么 `<parameters>true</parameters>` 极其重要？**
> Java 编译成 `.class` 字节码时，默认会把方法参数名 `serviceName` 擦除成 `arg0`。如果不开启 `-parameters`，Spring AI 解析 `@Tool` 方法生成 JSON Schema 发给大模型时，大模型看到的字段名会变成 `arg0`、`arg1`，导致大模型根本不知道该传什么参数！

### 2. 真实踩坑源码解析：为什么 `aegis-mock-llm/pom.xml` 要加 `<classifier>exec</classifier>`？
打开 `aegis-mock-llm/pom.xml` 第 31–38 行：
```xml
<plugin>
    <groupId>org.springframework.boot</groupId>
    <artifactId>spring-boot-maven-plugin</artifactId>
    <configuration>
        <classifier>exec</classifier>
    </configuration>
</plugin>
```
**背后原理（大厂多模块常见笔试/面试题）**：
* 默认情况下，`spring-boot-maven-plugin` 会把编译好的普通 JAR **重打包（repackage）** 成一个可执行 Fat JAR——你的业务 `.class` 文件会被挪到 `BOOT-INF/classes/` 目录下，外层只留 Spring Boot 的 `JarLauncher`。
* 我们的 `aegis-runtime` 在**测试阶段（`<scope>test</scope>`）** 需要引入 `MockLlmApplication` 和 `McpTargetApplication` 类来在 JUnit 5 里自动拉起嵌入式真实 HTTP 服务。如果它们被重打包成了 Fat JAR，Java 编译器去根路径找 `com.aegisops.mockllm.MockLlmApplication` 就会直接报 `ClassNotFoundException` / 找不到符号！
* 加上 `<classifier>exec</classifier>` 后，Maven 会**同时产出两个包**：
  1. `aegis-mock-llm-0.1.0-SNAPSHOT.jar`（标准普通 JAR，类在根路径，供测试依赖导入）；
  2. `aegis-mock-llm-0.1.0-SNAPSHOT-exec.jar`（可执行 Fat JAR，随时可以 `java -jar` 独立启动）。

### 3. 全系统五层架构全景图

理解完物理模块拆分，再看逻辑上的五层职责划分（后续所有章节都会精确落在这五层里）：

```mermaid
flowchart TD
    subgraph L1 ["第 1 层：接入与流式网关层 (Control & Streaming)"]
        C1["IncidentController: /diagnose 同步 & /ingest 异步接入"]
        C2["ApprovalController: /approvals/{id}/approve|reject 人工审批"]
        C3["RunStreamController: /runs/{id}/stream 非阻塞跨实例 SSE"]
        C4["SandboxController & Web Console (index.html)"]
    end

    subgraph L2 ["第 2 层：高并发流量治理与异步调度层 (Governance & Async)"]
        G1["AlertStormAggregator: Redis Lua 两阶段告警风暴聚合"]
        G2["LlmTokenRateLimiter: Redis Lua TPM/RPM 双阶段预扣校准"]
        G3["Kafka Claim & Hand-off + PreciseDelayScheduler(ZSet) + TracePipeline"]
        G4["RedisStreamSseBroker: Streams持久化 + 单共享Pub/Sub唤醒"]
    end

    subgraph L3 ["第 3 层：核心编排与安全护轨层 (Hybrid Engine & Guard)"]
        E1["HybridAgentEngine: Workflow确定性初筛 + 自研ReAct循环"]
        E2["PolicyGuard + ToolRiskRegistry: Fail-Safe分级/死循环/预算熔断"]
        E3["SandboxLogOffloader + WarmSandboxPool: Docker零挂载预热沙箱"]
    end

    subgraph L4 ["第 4 层：Durable Execution 持久化内核层 (State & Recovery)"]
        D1["LeaseManager: 原子抢占递增 epoch Fencing Token + 心跳续期"]
        D2["WriteAheadStepExecutor: (step_seq, sub_key) Replay + R1崩溃反查"]
        D3["HumanApprovalService & DurableReconciler: 同事务唤醒 + 扫表自愈"]
        D4["MySQL 4张核心表: agent_run / checkpoint / step_log / approval"]
    end

    subgraph L5 ["第 5 层：标准协议适配与外部靶场层 (Spring AI & MCP)"]
        P1["Spring AI OpenAiChatModel (internalToolExecutionEnabled=false)"]
        P2["Spring AI Streamable HTTP McpClient -> aegis-mcp-target (18082)"]
        P3["aegis-mock-llm (18081) / 真实 DeepSeek API"]
    end

    L1 --> L2 --> L3 --> L4
    L3 --> L5
```

### 4. `aegis-common` 里的模块边界守则
看看 `aegis-common/pom.xml`：它**只依赖了 `jackson-databind`、`jackson-datatype-jsr310`、`jakarta.validation-api`**，甚至连 `spring-boot-starter` 都不依赖！
* **为什么要这么干净？** 因为公共契约层（DTO、枚举、工具类）一旦绑死 Spring Web 或 JDBC，将来哪怕一个最轻量的 CLI 工具或评测脚本想复用 `DiagnosisReport`，都会被迫拖进几百 MB 无关依赖。

---

## 五、动手实验：IDEA 结构观察与 Maven 依赖树核验

1. 在 IDEA 左侧 Project 面板展开 `AegisOps`，观察根目录 `pom.xml` 与 4 个子模块目录的蓝色方块标识（表示 IDEA 已识别为标准 Maven Module）。
2. 在 PowerShell 里查看 `aegis-runtime` 的真实编译依赖树，亲眼验证它**没有**把 `aegis-mcp-target` 引入 `compile` 范围：
   ```powershell
   $env:JAVA_HOME="D:\work_software\Java\jdk-21"
   Set-Location "D:\JavaProjects\AegisOps"
   & "D:\work_software\JetBrains\IntelliJ IDEA Community Edition 2025.2.5\plugins\maven\lib\maven3\bin\mvn.cmd" -pl aegis-runtime dependency:tree -Dincludes=com.aegisops
   ```
   你会清晰看到：
   * `com.aegisops:aegis-common:jar:0.1.0-SNAPSHOT:compile`（正式代码可依赖）
   * `com.aegisops:aegis-mock-llm:jar:0.1.0-SNAPSHOT:test`（仅测试期可用）
   * `com.aegisops:aegis-mcp-target:jar:0.1.0-SNAPSHOT:test`（仅测试期可用）

---

## 六、避坑与面试升华

* **⚠️ 当前短板**：
  * 目前 4 个模块放在同一个 Git 仓库（Monorepo 模式），版本统一为 `0.1.0-SNAPSHOT`；另外 `aegis-runtime` 同时承载了 Web 网关控制器（Controller）和后台 Worker 消费执行器（`IncidentDispatchConsumer`）。在中小规模下这样部署简单、可水平扩多实例，但在超大规模下网关（I/O 密集 SSE 长连接）和 Worker（长耗时 Agent 调度）最好拆分为独立部署单元，避免互相影响 GC。
* **📌 生产延伸**：
  * 若后续扩展到百级微服务接入，可在 `aegis-runtime` 之前引入独立 `aegis-gateway`（专注鉴权、告警聚合、SSE 连接保持）与 Nacos 3.0 MCP Registry 动态发现企业存量业务服务。
* **🎙️ 一句话面试话术**：
  > “AegisOps 采用 Maven 多模块聚合架构，把纯契约（`common`）、核心运行时（`runtime`）、靶场工具端（`mcp-target`）与混沌替身（`mock-llm`）做了编译期硬隔离——`runtime` 正式代码只能通过标准 Streamable HTTP MCP 与 OpenAI HTTP 协议跨进程通信，配合 `classifier=exec` 兼顾独立部署与测试期嵌入式联调。”
