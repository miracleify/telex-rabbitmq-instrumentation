"""
@file telex_queue_processor/models/orchestrator.py
"""

from pydantic import BaseModel, Field, ConfigDict
from enum import Enum
from typing import Literal, Any

from sqlmodel import Session, SQLModel, Column, Field as SQLModelField, JSON, DateTime, Text
from typing import Optional, Any
from enum import Enum
from uuid import uuid4
from datetime import datetime, timezone

class ResponseMode(str, Enum):
    streaming = "streaming"
    webhook = "webhook"
    polling = "polling"


class Connection(BaseModel):
    model_config = ConfigDict(populate_by_name=True, serialize_by_alias=True, )

    from_: str = Field(alias="from")
    to: str
    condition: Literal["success", "failure"]


class Agent(BaseModel):
    id: str
    type: str
    url: str
    name: str
    responseMode: ResponseMode
    maxRetries: Optional[int] = None
    timeout: Optional[int] = None
    settings: Optional[dict[str, Any]] = None
    credentials: Optional[dict[str, Any]] = None


class WorkflowSettings(BaseModel):
    model_config = ConfigDict(extra="allow")


class Workflow(BaseModel):
    id: str
    name: str
    tags: Optional[list[str]] = list()
    meta: Optional[dict[str, Any]] = dict()
    description: Optional[str] = None
    agents: list[Agent]
    connections: list[Connection]
    settings: WorkflowSettings


class WorkflowExecutionStatus(str, Enum):
    pending = "pending"
    running = "running"
    completed = "completed"
    failed = "failed"


class StepExecutionStatus(str, Enum):
    pending = "pending"
    executing = "executing"
    completed = "completed"
    failed = "failed"


class WorkflowExecution(SQLModel, table=True):
    __tablename__ = "workflow_executions"

    id: str = SQLModelField(
        default_factory=lambda: str(uuid4()),
        primary_key=True
    )

    workflow_id: str = SQLModelField(
        index=True,
    )

    channel_id: str = SQLModelField()
    thread_id: str = SQLModelField()
    org_id: str = SQLModelField()

    status: WorkflowExecutionStatus = SQLModelField(
        default=WorkflowExecutionStatus.pending
    )

    current_step_id: Optional[str] = SQLModelField(
        default=None
    )

    a2a_task_id: Optional[str] = SQLModelField(
        default=None,
        index=True
    )

    context: dict[str, Any] = SQLModelField(
        default_factory=dict,
        sa_column=Column(JSON)
    )

    created_at: datetime = SQLModelField(
        default_factory=lambda: datetime.now(timezone.utc),
        sa_column=Column(DateTime)
    )

    completed_at: Optional[datetime] = SQLModelField(
        default=None,
        sa_column=Column(DateTime)
    )

    error_message: Optional[str] = SQLModelField(
        default=None,
        sa_column=Column(Text)
    )


class StepExecution(SQLModel, table=True):
    __tablename__ = "step_executions"

    id: str = SQLModelField(
        default_factory=lambda: str(uuid4()),
        primary_key=True
    )

    workflow_execution_id: str = SQLModelField(
        foreign_key="workflow_executions.id",
        index=True
    )

    agent_id: str = SQLModelField(index=True)

    a2a_task_id: Optional[str] = SQLModelField(
        default=None,
        index=True
    )

    status: StepExecutionStatus = SQLModelField(default=StepExecutionStatus.pending)

    retry_count: int = SQLModelField(default=0)

    output_data: Optional[dict[str, Any]] = SQLModelField(
        default=None,
        sa_column=Column(JSON)
    )

    created_at: datetime = SQLModelField(
        default_factory=datetime.now(timezone.utc),
        sa_column=Column(DateTime)
    )

    completed_at: Optional[datetime] = SQLModelField(
        default=None,
        sa_column=Column(DateTime)
    )

    error_message: Optional[str] = SQLModelField(
        default=None,
        sa_column=Column(Text)
    )
