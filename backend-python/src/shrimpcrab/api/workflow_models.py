"""Canonical Workflow DSL 1.0 and WebSocket event models."""

from __future__ import annotations

from datetime import datetime
from typing import Annotated, Any, Literal

from pydantic import Field, PositiveInt, model_validator

from shrimpcrab.api.models import ApiModel, Identifier


class Position(ApiModel):
    x: float
    y: float


class StartNode(ApiModel):
    id: Identifier
    type: Literal["start"]
    label: str = Field(min_length=1)
    position: Position | None = None
    output_key: str | None = Field(default=None, min_length=1)


class AgentNode(ApiModel):
    id: Identifier
    type: Literal["agent"]
    label: str = Field(min_length=1)
    position: Position | None = None
    output_key: str | None = Field(default=None, min_length=1)
    agent_instance_id: str | None = Field(default=None, min_length=1)
    role: str | None = None
    kind: Literal[
        "worker",
        "router",
        "aggregator",
        "judge",
        "orchestrator",
        "evaluator",
        "optimizer",
    ] | None = None
    input_template: str | None = None
    is_manager: bool | None = None


class ConditionNode(ApiModel):
    id: Identifier
    type: Literal["condition"]
    label: str = Field(min_length=1)
    position: Position | None = None
    expression: str = Field(min_length=1)


class EndNode(ApiModel):
    id: Identifier
    type: Literal["end"]
    label: str = Field(min_length=1)
    position: Position | None = None
    result_key: str | None = Field(default=None, min_length=1)


class ApprovalNode(ApiModel):
    id: Identifier
    type: Literal["approval"]
    label: str = Field(min_length=1)
    position: Position | None = None
    prompt: str = Field(min_length=1)
    approve_label: str | None = Field(default=None, min_length=1)
    reject_label: str | None = Field(default=None, min_length=1)
    allow_comment: bool = True


WorkflowNode = Annotated[
    StartNode | AgentNode | ConditionNode | ApprovalNode | EndNode,
    Field(discriminator="type"),
]


class WorkflowEdge(ApiModel):
    id: Identifier
    source: Identifier = Field(alias="from")
    target: Identifier = Field(alias="to")
    branch: Literal["yes", "no", "approved", "rejected"] | None = None
    label: str | None = None


class WorkflowExecutionConfig(ApiModel):
    mode: Literal["dag", "state-machine"]
    max_concurrency: PositiveInt
    timeout_sec: PositiveInt
    max_iterations: PositiveInt | None = None

    @model_validator(mode="after")
    def state_machine_requires_limit(self) -> WorkflowExecutionConfig:
        if self.mode == "state-machine" and self.max_iterations is None:
            raise ValueError("state-machine execution requires maxIterations")
        return self


class WorkflowWarning(ApiModel):
    code: str = Field(min_length=1)
    message: str = Field(min_length=1)


class WorkflowMetadata(ApiModel):
    source: Literal["canvas", "natural-language", "template", "fallback"] | None = None
    generated_by: str | None = None
    collaboration_pattern: str | None = None
    warnings: list[WorkflowWarning] | None = None


class WorkflowDsl(ApiModel):
    schema_version: Literal["1.0"]
    name: str = Field(min_length=1)
    description: str
    entry_node_id: Identifier
    nodes: list[WorkflowNode] = Field(min_length=3)
    edges: list[WorkflowEdge] = Field(min_length=2)
    execution: WorkflowExecutionConfig
    metadata: WorkflowMetadata | None = None


WorkflowExecutionStatus = Literal[
    "queued", "running", "interrupted", "paused", "succeeded", "failed", "cancelled"
]
WorkflowNodeExecutionStatus = Literal[
    "pending", "ready", "running", "succeeded", "failed", "skipped"
]


class WorkflowInterruptResponse(ApiModel):
    approved: bool
    comment: str | None = Field(default=None, max_length=2000)


class EventIdentity(ApiModel):
    event_id: Identifier
    execution_id: Identifier
    sequence: int = Field(ge=1)


class ReplayCursor(ApiModel):
    execution_id: Identifier
    after_sequence: int = Field(ge=0)


class WorkflowExecutionEvent(ApiModel):
    id: Identifier
    timestamp: datetime
    type: str = Field(min_length=1)
    node_id: str | None = None
    agent_name: str | None = None
    message: str
    details: dict[str, Any] | None = None
    sequence: int | None = Field(default=None, ge=1)


class WorkflowNodeStateSummary(ApiModel):
    node_id: Identifier
    type: Literal["start", "agent", "condition", "approval", "end"]
    label: str
    status: WorkflowNodeExecutionStatus
    agent_instance_id: str | None = None
    agent_name: str | None = None
    kind: str | None = None
    task: str | None = None
    started_at: datetime | None = None
    completed_at: datetime | None = None
    run_count: int = Field(ge=0)
    error: str | None = None
    degraded: bool | None = None


class WorkflowEventDelta(ApiModel):
    execution_id: Identifier
    user_id: Identifier
    project_id: str | None = None
    architecture_id: str | None = None
    workflow_name: str
    status: WorkflowExecutionStatus
    current_node_ids: list[str]
    event: WorkflowExecutionEvent
    node_states: list[WorkflowNodeStateSummary]
    final_output: str | None = None
    error: str | None = None


class ChatFrame(ApiModel):
    type: Literal["message", "start", "stop", "ping", "pong"]
    payload: str | dict[str, Any] | None = None


class SocketEnvelope(ApiModel):
    type: str = Field(min_length=1)
    payload: Any | None = None
    cursor: ReplayCursor | None = None
