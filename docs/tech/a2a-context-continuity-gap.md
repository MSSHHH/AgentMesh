# Agent 上下文连续性设计与实现

## 状态

已实现第一阶段：按 Agent 能力选择原生会话或远程会话恢复。该阶段不实现平台消息重放、历史摘要和跨机器会话迁移。

## 当前实现

- `NATIVE_SESSION`：Claude Code、Codex、OpenCode 和 Hermes 使用各自 CLI 的原生 session/resume 能力。
- `REMOTE_SESSION`：A2A 和 OpenClaw 使用稳定的远程上下文标识；A2A 请求和响应均透传 `contextId`。
- `NONE`：未声明会话能力的适配器保持无状态，不伪造上下文恢复能力。
- `agent_session_bindings` 只持久化 AgentMesh `contextId`、provider session ID、远程 context ID、状态目录和生命周期信息，不复制整段消息历史。
- 聊天与飞书按 `tenant + agent + conversationId` 绑定；一次 Workflow 内按 `tenant + agent + executionId + nodeId` 绑定。
- 云 Agent Runtime 使用 `contextId` 定位持久化目录，并恢复目录中的 CLI 原生 session；不会再为每次调用创建并删除临时 HOME。

Workflow Checkpoint 与 Agent Session 分工保持独立：Checkpoint 恢复平台图状态，Agent Session 恢复某个 Agent 私有对话上下文，长期 Memory 负责跨执行共享的项目知识。

## 风险

- 当前只保证同一服务器、持久化目录仍在时的恢复，不支持调度到另一台服务器后迁移原生 session。
- 第三方 A2A Agent 必须真正实现 `contextId` 语义；平台只能传递和保存该标识，不能替远端恢复其内部状态。
- 原生 session 明确返回“不存在/无效”时，平台会旋转 provider session 标识并新建会话；限流、网络错误等普通故障不会误触发重置。
- 平台不保存可供 replay 的完整消息历史，因此 Agent 不支持原生/远程 session 时会明确保持无状态。

## 后续范围（本阶段不实现）

1. 跨机器 session 存储、调度亲和或迁移。
2. 平台级消息 replay、旧消息摘要和窗口压缩。
3. 会话 TTL、归档和运维清理策略。
4. 第三方 A2A Agent 的能力协商标准化。

## 验收标准

- 同一 conversation 或同一次 Workflow execution 中，同一 Agent 的连续调用复用相同绑定。
- 不同租户、conversation、execution、node 和 Agent 的上下文互不串用。
- 平台或云 Agent Runtime 进程重启后，只要数据库和 session volume 仍在，原生会话仍可恢复。
- 无法恢复且 provider 明确返回 session/context 不存在时，受控创建新会话，不进行隐式消息重放。
- `contextId` 只负责远程 Agent 私有会话连续性，不替代 Workflow Checkpoint，也不直接充当跨 Agent 公共长期记忆。
