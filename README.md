# AegisOps — 生产级持久化 AI Agent 运行时与线上故障自愈平台

> **技术栈**：Java 21 · Spring Boot 3.4.5 · Spring AI 1.1.2 · MCP (Streamable HTTP) · JUC / Virtual Threads · MySQL 8 · Redis 7 · Kafka 3.9 · Docker Sandbox
> **核心理念**：协议接入用标准生态（Spring AI + MCP），核心持久化运行时与高并发治理层全部 Java 21 自研；以《知光知识分享社区》微服务为真实故障靶场。

## 项目模块结构

```text
AegisOps/
├── docs/                  # 面向学习的完整文档体系（蓝图、代码解析笔记、ADR、测试报告）
├── aegis-common/          # 领域模型、状态机枚举、协议 DTO、确定性幂等键工具
├── aegis-mock-llm/        # OpenAI 兼容 Mock LLM Server（支持流式、ToolCall、TTFT/429/超时混沌注入）
├── aegis-mcp-target/      # Spring AI Streamable HTTP MCP Server（封装靶场监控/日志/DB/变更工具）
├── aegis-runtime/         # 自研 Durable Agent 运行时核心引擎（Workflow + ReAct + Checkpoint + 治理层）
└── docker-compose.yml     # 隔离端口一键启动 MySQL(3307) / Redis(6380) / Kafka(9094)
```

## 快速启动（Phase 1 MVP）

1. **编译并运行全量测试（无需外部 API Key，内置 Mock LLM 确定性集成测试）**
   ```powershell
   $env:JAVA_HOME="D:\work_software\Java\jdk-21"
   & "D:\work_software\JetBrains\IntelliJ IDEA Community Edition 2025.2.5\plugins\maven\lib\maven3\bin\mvn.cmd" test
   ```
2. **启动基础设施（Phase 2+ 启用 MySQL / Redis / Kafka）**
   ```powershell
   docker compose up -d
   ```

## 学习文档导航

- [00-项目蓝图与两轮深度Review](docs/00-项目蓝图与两轮深度Review.md)
- [01-架构与模块导读](docs/01-架构与模块导读.md)
- [ADR-001：技术选型与控制权边界](docs/adr/ADR-001-技术选型与控制权边界.md)
- [ADR-002：持久化状态机与防脑裂设计](docs/adr/ADR-002-持久化状态机与防脑裂设计.md)
- [ADR-003：高并发治理与跨实例SSE架构决策](docs/adr/ADR-003-高并发治理与跨实例SSE架构决策.md)
- [02-Phase1-代码解析笔记](docs/02-Phase1-代码解析笔记.md)
- [03-Phase1-测试与验证报告](docs/03-Phase1-测试与验证报告.md)
- [04-Phase2-代码解析笔记](docs/04-Phase2-代码解析笔记.md)
- [05-Phase2-测试与验证报告](docs/05-Phase2-测试与验证报告.md)
- [06-Phase3-代码解析笔记](docs/06-Phase3-代码解析笔记.md)
- [07-Phase3-测试与验证报告](docs/07-Phase3-测试与验证报告.md)
