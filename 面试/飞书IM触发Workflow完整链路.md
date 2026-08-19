# 飞书 IM 触发 Workflow：完整链路与面试讲解

本文按当前 AgentMesh / ShrimpCrab 的真实 Python 实现整理，覆盖飞书消息接入、团队路由、持久化执行、ADK 调度、结果回传与故障恢复。

## 一句话概括

飞书是 Workflow 的外部消息入口。Workflow Worker 从数据库加载启用的飞书配置，为每条 Integration 建立一条飞书 WebSocket 长连接；收到消息后，先在 PostgreSQL 中幂等地创建 Workflow Execution 和后台 Job，再异步执行 ADK Workflow，最后通过飞书 OpenAPI 回复结果。

~~~
飞书消息
  ↓ WebSocket
飞书连接子进程
  ↓ multiprocessing.Queue
Feishu Gateway
  ↓ PostgreSQL：Execution + Job
Workflow Worker
  ↓ ADK / Agent / Tool
PostgreSQL：State + Event + Checkpoint
  ↓ 飞书 OpenAPI
飞书结果回复
~~~

---

## 1. 先区分几个概念

### 1.1 Workflow Definition 与 Workflow Execution

Workflow Definition 是工作流定义，即 React Flow 画布最终保存的 workflowDsl：节点、边、条件、审批和执行配置。

Workflow Execution 是一次具体运行。例如用户在飞书发送“帮我分析这个项目”，平台会基于当前团队 Workflow 创建一次新的 Execution。

~~~
同一份 Workflow Definition Snapshot
├── Execution A：飞书消息 1
├── Execution B：飞书消息 2
└── Execution C：网页手动触发
~~~

### 1.2 系统中的两类队列

| 队列 | 传递方向 | 用途 | 是否持久化 |
|---|---|---|---|
| multiprocessing.Queue | 飞书连接子进程 → Gateway 主进程 | 传递刚收到的飞书消息 | 否 |
| PostgreSQL Job Queue | Bridge → Workflow Worker | 调度执行、恢复和飞书回复 | 是 |

飞书不会直接把消息写到项目队列。它先通过 WebSocket 推送事件给 SDK；SDK 触发回调后，项目才主动将消息写入 multiprocessing.Queue。

### 1.3 Worker、Gateway 与连接子进程

~~~
workflow-worker 容器 / Python 主进程
├── worker_task：消费数据库 Job，执行 Workflow
├── gateway_task：同步飞书配置、管理连接集合
└── 多个飞书 WebSocket 子进程：每条 Integration 一条连接
~~~

- worker_task 和 gateway_task 是同一 Python 主进程的两个 asyncio Task。
- 每条飞书 WebSocket 才是一个独立 OS 子进程。
- Docker Compose 中叫 gateway 的 Nginx 容器是旧 HTTP/WebSocket 兼容入口，与 FeishuGatewayService 不同。

---

## 2. 飞书如何绑定到团队

关联不由 chatId 或 App ID 自动推导，而是平台在 integrations 表显式保存绑定关系。

~~~
Integration
├── user_id：归属哪个平台用户 / 租户
├── provider：feishu
├── scope：team 或 agent
├── subject_id：团队 ID 或 Agent ID
├── app_id：飞书应用 ID
├── encrypted_app_secret：加密保存的应用密钥
├── chat_id：可选的群聊过滤条件
└── enabled：是否启用
~~~

唯一约束为：

~~~
user_id + provider + scope + subject_id
~~~

### 2.1 配置阶段

团队页面调用：

~~~
POST /api/integrations/feishu/config/team/{teamId}
~~~

请求携带 App ID、App Secret 和可选 chatId。后端先校验团队归属当前用户，再保存 Integration；App Secret 使用信封加密后入库，查询配置时仅返回掩码。

### 2.2 运行阶段

某条飞书连接收到消息后，Gateway 将该连接的 integrationId 传给 Bridge。Bridge 查询 Integration，拿到：

~~~
scope = team
subject_id = teamId
~~~

之后查询 Team，并从：

~~~
team.manifest.workflowDsl
~~~

读取对应团队保存的 Workflow DSL。

~~~
飞书连接子进程
  ↓ integrationId
integrations 表
  ↓ scope = team, subject_id = teamId
teams 表
  ↓ manifest.workflowDsl
创建该团队的 Workflow Execution
~~~

chatId 仅用于群聊白名单过滤：配置后仅接收指定群消息；它不负责决定使用哪个团队。

---

## 3. 服务启动与角色划分

只有 workflow-worker 服务启动时，才会创建 Workflow Worker 和飞书 Gateway：

~~~python
worker_task = asyncio.create_task(workflow_worker.run())
gateway_task = asyncio.create_task(feishu_gateway.run())
~~~

### 3.1 worker_task：执行 Workflow

worker_task 持续消费 PostgreSQL Job Queue，主要处理：

~~~
workflow.execute
workflow.resume
feishu.reply
feishu.workflow.reply
chat-agent-invocation
~~~

对于 workflow.execute，它通过 executionId 查询 Execution 与 Definition Snapshot，编译 ADK 图、调用 Agent/Tool，并持续写入状态、事件和 Checkpoint。

### 3.2 gateway_task：维护飞书连接

gateway_task 不执行 Agent。它默认每 15 秒扫描一次 integrations 表中：

~~~
provider = feishu
enabled = true
~~~

的记录，并与内存中的连接集合比较。

| 变化 | Gateway 动作 |
|---|---|
| Worker 刚启动 | 为所有启用配置建立连接 |
| 新增飞书配置 | 下次扫描时建立连接 |
| 更新凭证 | updated_at 变化，停止旧连接并建立新连接 |
| 禁用配置 | 停止连接 |
| 连接子进程退出 | 下次扫描时重新创建 |

---

## 4. 飞书 WebSocket 如何建立

项目使用 lark-channel-sdk，不手写底层 WebSocket 协议。

Gateway 发现新 Integration 时，在主进程创建一个 multiprocessing.Process：

~~~python
process = context.Process(
    target=_run_channel_process,
    args=(spec, events),
    name=f"feishu-ws-{spec.integration_id}",
)
process.start()
~~~

子进程内调用飞书 Channel SDK：

~~~python
channel = FeishuChannel(
    app_id=spec.app_id,
    app_secret=spec.app_secret,
    encrypt_key=spec.encrypt_key,
    verification_token=spec.verification_token,
    transport=TransportConfig(kind="ws", auto_reconnect=True),
)

channel.on("message", on_message)
await channel.connect_until_ready(timeout=30)
~~~

连接由 AgentMesh 主动向飞书发起：

~~~
AgentMesh Worker ──主动建立出站连接──▶ 飞书
~~~

因此长连接模式不需要公网 HTTPS 回调地址或内网穿透。SDK 负责飞书协议、认证、Frame 收发和 SDK 层自动重连；项目额外实现指数退避和进程级重建。

### 为什么一个 Integration 一个连接子进程

- 让不同飞书应用的 SDK 事件循环相互隔离；
- 一个连接异常不影响 Workflow Worker 主循环；
- 网络接收不会被慢速 Agent 执行阻塞；
- 支持多个用户分别配置飞书应用。

当前实现按 integrationId 建连接，不按 appId 复用。如果多个团队配置相同 App ID，会建立多条连接；生产化可以改为按 App ID 共享连接，再按规则分发消息。

---

## 5. 飞书消息如何进入 Workflow

### 5.1 SDK 回调与进程间队列

飞书推送消息后，SDK 在连接子进程触发：

~~~python
channel.on("message", on_message)
~~~

回调提取：

~~~
messageId、chatId、threadId、senderId、text
~~~

并将标准化消息写入 multiprocessing.Queue：

~~~python
events.put_nowait({
    "type": "message",
    "message": {...},
})
~~~

连接子进程不查询数据库，也不执行 Workflow。

### 5.2 Gateway 消费消息

Gateway 为每条连接创建 _consume_events 消费协程。由于 multiprocessing.Queue.get 是阻塞操作，代码通过：

~~~python
await asyncio.to_thread(events.get, True, 1.0)
~~~

避免阻塞主事件循环。

消息被转换为与传输方式无关的 FeishuEvent：

~~~python
FeishuEvent(
    event_id=message_id,
    message_id=message_id,
    chat_id=chat_id,
    sender_id=sender_id,
    text=text,
    thread_id=thread_id,
)
~~~

随后调用 FeishuWorkflowBridge.accept_event。至此，后续业务逻辑无需关心消息来自 WebSocket 还是 HTTP Webhook。

~~~
WebSocket ──┐
            ├──▶ FeishuEvent ──▶ FeishuWorkflowBridge
HTTP Webhook ┘
~~~

---

## 6. 如何持久化“这次工作流运行”

飞书消息通过团队绑定、chatId 过滤和 DSL 校验后，Bridge 调用：

~~~python
WorkflowRuntimeRepository.create_execution(...)
~~~

该方法在同一个 PostgreSQL 事务中完成四件事。

### 6.1 创建或复用 Definition Snapshot

表：workflow_runtime.workflow_definition_snapshots。

| 字段 | 作用 |
|---|---|
| dsl | 原始 Workflow DSL，JSONB |
| normalized_ir | 后端规范化 IR，JSONB |
| schema_version | DSL 版本 |
| content_sha256 | DSL + IR 内容哈希 |

相同租户、相同 DSL + IR 只保留一份 Snapshot；画布变更后哈希变化，才产生新的 Snapshot。

### 6.2 创建 Workflow Execution

表：workflow_runtime.workflow_executions。

典型记录：

~~~json
{
  "id": "exec-001",
  "definitionSnapshotId": "snapshot-001",
  "status": "queued",
  "input": {
    "task": "帮我分析这个项目",
    "conversationId": "feishu:integration:chat:thread",
    "feishu": {
      "integrationId": "...",
      "eventId": "...",
      "messageId": "..."
    }
  },
  "state": {},
  "timeoutAt": "..."
}
~~~

Execution 保存本次任务输入、所用定义版本、状态、运行态数据、最终结果、异常和超时信息。

### 6.3 投递 workflow.execute Job

同时插入 PostgreSQL Job Queue：

~~~json
{
  "queue": "workflow",
  "kind": "workflow.execute",
  "payload": { "executionId": "exec-001" }
}
~~~

Worker 后续拿到的不是飞书原始消息，而是 executionId。它再回查 Execution 和 Snapshot，恢复完整上下文后执行。

### 6.4 写入初始 Event

系统还写入：

~~~
type = execution.queued
sequence = 1
~~~

后续节点开始、完成、失败、暂停、恢复都会继续写 Event。

### 6.5 为什么这一步可靠

数据库 Session 使用事务：

~~~python
async with self.session_factory() as session, session.begin():
    yield session
~~~

因此下列记录原子提交：

~~~
Definition Snapshot + Workflow Execution + workflow.execute Job + execution.queued Event
~~~

要么全部提交，要么全部回滚，避免 Execution 已创建但无 Job，或 Job 已投递却找不到 Execution。

### 6.6 飞书消息幂等

飞书可能重投消息，系统使用：

~~~
feishu:{integrationId}:{eventId}
~~~

作为 idempotency_key，并通过 tenant_id + idempotency_key 唯一约束兜底。重复事件会返回已有 Execution，不会重复跑 Workflow。

---

## 7. Worker 如何执行与恢复

Worker 领取 workflow.execute 后：

~~~
executionId
  ↓
查询 WorkflowExecution
  ↓
根据 definition_snapshot_id 查询 DSL + IR
  ↓
编译为平台 GraphSpec / ADK Workflow
  ↓
调用 Agent、Tool 与 Memory
  ↓
持续写入状态、事件与 Checkpoint
~~~

运行过程中主要写入：

| 表 | 含义 |
|---|---|
| workflow_activations | 某个节点的一次激活 |
| workflow_attempts | 节点的执行或重试尝试 |
| workflow_checkpoints | 可恢复的状态与 ADK Events |
| workflow_interrupts | 人工审批等待状态和回复 |
| workflow_events | 有序执行轨迹 |

因此 Worker 崩溃不会丢失已受理任务：重启后可从 Job、Execution 和 Checkpoint 恢复。WebSocket 断开只影响接收新消息，不影响已经持久化的 Workflow。

---

## 8. 飞书中的审批与结果回复

### 8.1 人工审批

Approval 节点触发后：

~~~
Execution → interrupted
  ↓
写入 WorkflowInterrupt
  ↓
飞书回复审批问题
~~~

用户回复“批准/同意/approve”或“拒绝/不同意/reject”后，Bridge 将结果写入 Interrupt，并投递 workflow.resume。Worker 从 Checkpoint 继续执行。

当前实现按同一 chatId 查找最近等待审批的 Execution。若同一群内同时出现多个审批，存在语义歧义；生产化可使用带 interruptId 的飞书卡片按钮，或要求命令携带 Execution ID。

### 8.2 结果回复

创建 Execution 后，系统先异步回复“已收到，Workflow 已开始执行”，并投递 feishu.workflow.reply Job。

| Execution 状态 | 行为 |
|---|---|
| running | 延迟后再次检查 |
| interrupted | 回复审批问题 |
| succeeded | 回复 final_result |
| failed/cancelled | 回复错误信息 |

发送时，系统获取并缓存 tenant_access_token，调用：

~~~
POST /open-apis/im/v1/messages/{message_id}/reply
~~~

因此最终结果会作为原消息的回复回传飞书。入站使用 WebSocket，出站回复使用飞书 HTTP OpenAPI。

---

## 9. 可靠性设计总结

| 风险 | 当前应对 |
|---|---|
| 飞书事件重复推送 | integrationId + eventId 幂等键 |
| 网络闪断 | SDK auto_reconnect |
| 连接初始化失败 | 指数退避，最长 60 秒 |
| WebSocket 子进程崩溃 | Gateway reconcile 自动重建 |
| Worker 执行中崩溃 | Job lease 恢复、Execution/Checkpoint 持久化 |
| 用户修改画布 | Execution 引用不可变 Definition Snapshot |
| 飞书回复失败 | 回复 Job 重试 |
| App Secret 泄露 | 信封加密存储，接口仅返回掩码 |
| 无关群聊触发 | 可选 chatId 白名单 |

关键认识：WebSocket 只解决实时传输；真正保障任务可靠性的是幂等、数据库事务、持久化 Execution、Job Queue 与 Checkpoint。

---

## 10. 面试 90 秒表达

> 我把飞书作为多 Agent Workflow 的外部触发入口。用户在团队页配置飞书应用后，后端将凭证加密保存，并通过 scope=team 和 subjectId=teamId 绑定到具体团队。Workflow Worker 启动时会启动 Feishu Gateway，它每 15 秒同步数据库中的启用配置，并为每条 Integration 创建独立的飞书 WebSocket 子进程。子进程只负责通过飞书 Channel SDK 接收消息，再通过进程间队列将标准化事件交给 Gateway。
>
> Gateway 根据 integrationId 找到绑定团队，读取团队保存的 Workflow DSL；它不会在 WebSocket 回调中同步运行 Agent，而是先校验 DSL，幂等创建 Definition Snapshot、Workflow Execution 和 workflow.execute 数据库任务。Worker 异步领取任务，以 ADK 执行工作流并持续持久化节点状态、事件和 Checkpoint。最终结果通过飞书 OpenAPI 回复到原消息；审批节点则支持在飞书内通过批准/拒绝触发 Workflow Resume。这样长连接只负责实时收消息，可靠性由 PostgreSQL 中的 Execution、Job 和 Checkpoint 保证。

---

## 11. 常见追问

### 为什么不在 WebSocket 回调中直接运行 Workflow？

Agent 执行可能耗时数分钟且会失败、暂停或需要审批。同步执行会阻塞消息接收，也无法可靠处理进程重启。正确方式是回调快速持久化 Execution 和 Job，交给 Worker 异步执行。

### WebSocket 断开后正在运行的任务会怎样？

不受影响。消息已经转换为数据库中的 Execution 和 Job；断线只影响接收新消息。已有任务继续执行，或在 Worker 重启后通过 Job 和 Checkpoint 恢复。

### 为什么相同飞书消息不会执行两次？

通过 feishu:{integrationId}:{eventId} 构造幂等键，并由数据库唯一约束兜底。

### 如何确保画布修改不影响正在运行的流程？

Execution 引用创建时的 Definition Snapshot；画布更新产生新的定义内容哈希，旧 Execution 始终使用旧 Snapshot。

### 一个团队是否一定对应一条 WebSocket？

当前实现是一条 Integration 对应一条 WebSocket。团队绑定通常等价于一个团队一条连接，但 Agent 绑定也会创建连接；同一个 App ID 被多个团队重复配置时也会产生多条连接。

---

## 12. 关键代码索引

| 文件 | 职责 |
|---|---|
| backend-python/src/shrimpcrab/app.py | 启动 Workflow Worker 与 Feishu Gateway |
| backend-python/src/shrimpcrab/api/integration_routes.py | 保存、更新、禁用飞书配置 |
| backend-python/src/shrimpcrab/persistence/control_plane.py | Integration 数据模型 |
| backend-python/src/shrimpcrab/integrations/feishu_gateway.py | 扫描配置、创建连接进程、消费进程间队列 |
| backend-python/src/shrimpcrab/integrations/feishu.py | 团队路由、创建 Execution、审批与飞书回复 |
| backend-python/src/shrimpcrab/workflow/runtime.py | Snapshot、Execution、Job 和 Event 原子创建 |
| backend-python/src/shrimpcrab/workflow/worker_service.py | 消费 Job 并分发执行和飞书回复 |
| backend-python/src/shrimpcrab/persistence/workflow_models.py | Execution、Checkpoint、Interrupt、Event 数据模型 |
