# Technical Decision: Project Memory

## 决策状态

- 状态：Proposed
- 日期：2026-07-23
- 范围：Project Workspace、Workflow Executor、Agent Runtime Context

## 背景

平台当前已经实现“一项目一 Project Workspace”。同一项目中的 Agent 共享源码、需求文档、handoff 和 artifacts，Workflow Executor 会识别节点执行前后的文件变化，并把上游输出和 artifact preview 传递给下游节点。

Project Workspace 解决了“项目资料保存在哪里、多个 Agent 如何共享文件”的问题，但随着项目文件和 Workflow 历史增长，还需要解决：

- 无法把整个 Workspace 放入有限的模型上下文。
- 关键事实、架构决策和失败经验分散在多个文件与运行记录中。
- 新旧事实可能冲突，单纯向量检索无法判断当前有效版本。
- 每次 Workflow 都可能重复理解项目背景，增加 token、延迟和不一致性。
- 临时 Workflow 状态与跨运行长期知识需要分开管理。

## 决策

将 Project 抽象为具有长期记忆的“虚拟 Agent”，保留 TypeScript 主后端和现有 Workflow DSL，新增独立的 Python Project Memory Service：

```text
TypeScript Platform Backend
├── Project / Agent 管理
├── Workflow Executor
├── Agent CLI Runner
├── Workspace / Handoff / Artifact
└── Workflow 完成后提交记忆整理任务
                 ↓ HTTP / durable queue
Python Project Memory Service
├── LangMem Memory Store Manager
├── ReflectionExecutor
├── Project Memory Curator
├── 项目级 Schema 与准入规则
└── LangGraph-compatible Store
                 ↓
Persistent Memory Store + Full-text / Vector Index
```

不为了使用 LangMem 重写现有 TypeScript 后端。Python 服务只承担 AI 记忆数据面的提取、整理、索引和检索。

## 记忆分层

### Semantic Memory
记忆采用 Claude Code 的四分类法，每条记忆带一行 `description`，用于查询时的相关性选择：

### User Memory

保存用户画像：角色、专长、偏好、目标和协作方式。始终属于用户私有，不跨用户共享。

### Project Memory

保存项目事实和团队约定：技术栈、需求、决策、截止日期、事件、约束、已确认的错误根因，以及测试要求、编码规范、交付物规则等执行约定（吸收原 Semantic 与 Procedural）。允许更新、失效和被新事实取代。

### Reference Memory

保存外部系统指引：团队依赖的外部服务、工具、API 和集成契约的接入指针。

### Feedback Memory

保存用户的明确纠正与确认（含 Why 与 How to apply），例如复盘结论、错误修正和对事实的确认。主要追加，旧记录可被 Auto Dream 压缩合并。

排除规则：不保存可以从代码或 git 历史推导的内容，包括代码模式、架构、文件路径、修复配方、文档重复和临时任务细节。

### Workflow State

继续由 Workflow Snapshot 管理节点状态、分支、输入输出、错误和恢复点。它是单次运行状态，不属于项目长期记忆。

## Memory Curator

Memory Curator 是平台定义的记忆整理角色，不是独立的标准框架名称：

```text
Project Memory Curator
≈ LangMem Memory Store Manager
+ ReflectionExecutor
+ 项目级自定义规则
```

- Memory Store Manager：读取新运行记录和已有记忆，生成 INSERT、UPDATE、MERGE、SUPERSEDE、DISPUTE 或 IGNORE 操作。
- ReflectionExecutor：在主 Workflow 返回后调度后台反思任务，避免记忆整理增加主链路延迟。
- 项目级自定义规则：定义哪些项目事实值得记录、来源优先级、冲突处理、敏感信息过滤和记忆生命周期。

Agent 不直接修改正式项目记忆。Workflow 完成后，Curator 收集节点输出、handoff 和 artifact diff，生成带来源的候选记忆，再执行校验、去重和持久化。

## 写入流程

```text
Workflow completed
  -> durable memory job
  -> collect node outputs / handoffs / artifact diffs
  -> structured extraction
  -> retrieve related existing memories
  -> validate / deduplicate / resolve or flag conflict
  -> persist memory and version history
  -> update project profile and indexes
```

建议结构化字段：

```text
id, userId, projectId, type, topic, content, status,
importance, confidence, sourcePath, executionId, nodeId,
supersedes, createdAt, updatedAt
```

正式记忆必须保留来源。未经验证的 Agent 猜测不能覆盖用户确认、正式项目文档或测试结果。

## 读取流程

节点执行前由 TypeScript Context Builder 调用 Memory Service：

```text
Project core profile
+ 按四类配额打包的 task-relevant 记忆 Top-K
+ 可选 LLM relevance selector（按 description 精排）
+ 超过 1 天的记忆注入过时警告
+ upstream handoff
+ current node task
-> token-budgeted runtime prompt
-> Agent CLI
```

检索使用 Hybrid Retrieval：

- 全文检索：错误码、函数名、文件名和精确术语。
- 向量检索：语义相近但表述不同的内容。
- Metadata Filter：强制限定 userId、projectId、memory type 和 active status。
- Rerank：综合相似度、重要性、时间、可信度和来源质量。
- 可选 LLM Selector：按 description 从候选中选择最相关记忆（默认关闭，需相应放宽检索超时）。
- Staleness：超过 1 天的记忆在注入时带“点时间观察，使用前与当前代码核对”的警告。

## 隔离模型

建议 Namespace：

```text
users/{userId}/projects/{projectId}/user
users/{userId}/projects/{projectId}/project
users/{userId}/projects/{projectId}/reference
users/{userId}/projects/{projectId}/feedback
```

Project Memory 只属于 Project，不写入某个 Agent 的私有 Workspace。Agent 个性化记忆继续保存在 Agent Workspace；CLI 自身的原生记忆继续由对应 CLI 管理。

## 服务接口草案

```text
POST /v1/memories/curate
POST /v1/memories/search
GET  /v1/memories/{projectId}/profile
GET  /v1/jobs/{jobId}
POST /v1/memories/{memoryId}/approve
```

所有请求必须携带并校验 userId、projectId；写入任务还应包含 executionId。

## 可靠性要求

ReflectionExecutor 负责执行后台反思，但不替代可靠消息队列。正式实现需要 durable job/outbox：

- pending、processing、completed、failed 状态。
- 失败重试与最大重试次数。
- 幂等键建议使用 projectId + executionId + curatorVersion。
- 服务重启后可恢复未完成任务。
- 记忆整理失败不能改变已成功的 Workflow 状态。

## 分阶段实施

### Phase 1：可运行闭环

- Python FastAPI Memory Service。
- LangMem Memory Store Manager 与 ReflectionExecutor。
- User、Project、Reference、Feedback 四类 Schema，每条记忆带 description。
- Workflow 完成后异步 Curate。
- 节点执行前检索并按 token budget 注入。
- 支持 INSERT、UPDATE、IGNORE。

### Phase 2：可靠性与质量

- Durable queue/outbox、重试和幂等。
- MERGE、SUPERSEDE、DISPUTE。
- 全文与向量混合检索。
- 来源追踪、版本历史和人工审核。
- 记忆召回率、冲突率、延迟和 token 节省指标。

### Phase 3：高级能力

- Auto Dream：按 24h + ≥5 次执行门控，周期执行 orient → gather → consolidate → prune，合并重复、更新过时、压缩旧 Feedback。
- 基于反馈的记忆质量评估。
- 必要时引入时序知识图谱；第一版不引入。

## 非目标

- 不替换 Claude Code、Codex、OpenClaw 等 CLI 的内部上下文管理。
- 不把全部 Project Workspace 文件复制进记忆库。
- 不让向量库成为项目事实的唯一真相来源。
- 不允许未经来源验证的模型输出直接覆盖高可信项目事实。
