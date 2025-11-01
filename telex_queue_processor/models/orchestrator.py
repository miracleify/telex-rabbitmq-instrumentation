"""
@file telex_queue_processor/models/orchestrator.py
"""
import json
from pydantic import BaseModel, Field, ConfigDict, model_validator
from enum import Enum
from typing import Literal, Any, Union, Optional
from pydantic.dataclasses import dataclass
from dataclasses import field
import dataclasses
from urllib.parse import urljoin

from sqlmodel import (
    Session,
    SQLModel,
    Column,
    Field as SQLModelField,
    JSON,
    DateTime,
    Text,
)
from enum import Enum
from uuid import uuid4
from datetime import datetime, timezone
from telex_queue_processor.config.app_config import config
from telex_queue_processor.services.http_client import HttpClient

http_client = HttpClient()
    
NodeConfigValueType = Literal["string", "number", "list", "boolean", "object"]
NodeConfigValue = Union[str, int, float, list, bool, dict]

class ResponseMode(str, Enum):
    streaming = "streaming"
    webhook = "webhook"
    polling = "polling"


class ConnectionObject(BaseModel):
    node: str
    type: str = "main"
    index: int = 0


class Connection(BaseModel):
    main: list[list[ConnectionObject]]

    model_config = ConfigDict(
        populate_by_name=True,
        serialize_by_alias=True,
    )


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
    executionOrder: str = "v1"

    model_config = ConfigDict(extra="allow")


class BaseParamsModel(BaseModel):
    options: dict[str, Any] = dict()
    model_config = ConfigDict(extra="allow")


class LangchainOpenAIModelId(BaseModel):
    value: str
    mode: Optional[str]


class LangchainOpenAIMessage(BaseModel):
    content: str
    role: Optional[str] = None


class LangchainOpenAIMessages(BaseModel):
    values: list[LangchainOpenAIMessage]

    @model_validator(mode="after")
    def remove_templated_messages(self) -> "LangchainOpenAIMessages":
        self.values = [
            m
            for m in self.values
            if not (
                isinstance(m.content, str)
                and m.content.strip().startswith("={{")
                and "$json.message.content" in m.content
            )
        ]
        return self


class LangchainOpenAIParams(BaseParamsModel):
    modelId: LangchainOpenAIModelId
    messages: LangchainOpenAIMessages

class MCPNodeParams(BaseParamsModel):
    server_url: str
    tool_name: str
    tool_params: dict[str, Any]

A2ASkillInputOutputMode = Literal["text/plain", "application/json", "image/png", "image/jpg"] 

class A2ASubskillParam(BaseModel):
    id: str 
    name: str 
    description: str 
    tags: list[str] 
    examples: list[str] 
    inputModes: A2ASkillInputOutputMode
    outputModes: A2ASkillInputOutputMode
    
class A2ANodeParams(BaseParamsModel):
    subskill_schema: A2ASubskillParam
    url: str


class N8NNodeParams(BaseParamsModel):
    url: str
    n8n_node_name: str

WorkflowNodeParameters = Union[LangchainOpenAIParams, MCPNodeParams, BaseParamsModel, A2ANodeParams, N8NNodeParams]


class WorkflowNode(BaseModel):
    id: str
    name: str
    type: str
    typeVersion: float = "1.0.0"
    description: Optional[str] = ""
    webhookId: Optional[str] = None
    url: Optional[str] = None
    parameters: Optional[WorkflowNodeParameters] = None
    children: Optional[list["WorkflowNode"]] = list()
    a2a_id: Optional[str] = None

    is_trigger_node: bool = False
    is_n8n_node: bool = False
    is_n8n_llm_node: bool = False
    is_a2a_node: bool = False
    is_mcp_node: bool = False

    _trigger_nodes = [
        "@n8n/n8n-nodes-langchain.chatTrigger",
        "n8n-nodes -base.manualTrigger",
    ]

    next_node: Optional["WorkflowNode"] = None

    def model_post_init(self, _):
        if self.children:
            self.next_node = self.children[0]

        if self.type in self._trigger_nodes:
            self.is_trigger_node = True

        if self.type == "@n8n/n8n-nodes-langchain.chatTrigger":
            self.url = "https://agents.telex.im/telex-ai"
            self.is_n8n_node = True

            if config.is_staging:
                self.a2a_id = ""
            elif config.is_production:
                self.a2a_id = ""
        elif self.type == "@n8n/n8n-nodes-langchain.openAi":
            self.is_n8n_llm_node = True
        elif self.type.startswith("mcp"):
            self.is_mcp_node = True
        elif self.type.startswith("a2a"):
            self.is_a2a_node = True
        elif self.type.startswith("n8n"):
            self.is_n8n_node = True
        elif "n8n" in self.type:
            self.is_n8n_node = True


class Workflow(BaseModel):
    name: str
    nodes: list[WorkflowNode]


    id: Optional[str] = None
    connections: Optional[dict[str, Connection]] = dict()
    settings: Optional[WorkflowSettings] = None
    active: bool = False
    tags: Optional[list[str]] = list()
    meta: Optional[dict[str, Any]] = dict()
    description: Optional[str] = None
    short_description: Optional[str] = None
    long_description: Optional[str] = None


class WorkflowExecutionStatus(str, Enum):
    pending = "pending"
    paused = "paused"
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

    id: str = SQLModelField(default_factory=lambda: str(uuid4()), primary_key=True)

    workflow_id: str = SQLModelField(
        index=True,
    )

    channel_id: str = SQLModelField()
    thread_id: str = SQLModelField()
    org_id: str = SQLModelField()

    status: WorkflowExecutionStatus = SQLModelField(
        default=WorkflowExecutionStatus.pending
    )

    current_step_name: Optional[str] = SQLModelField(default=None)

    a2a_task_id: Optional[str] = SQLModelField(default=None, index=True)

    context: dict[str, Any] = SQLModelField(
        default_factory=dict, sa_column=Column(JSON)
    )

    created_at: datetime = SQLModelField(
        default_factory=lambda: datetime.now(timezone.utc), sa_column=Column(DateTime)
    )

    completed_at: Optional[datetime] = SQLModelField(
        default=None, sa_column=Column(DateTime)
    )

    error_message: Optional[str] = SQLModelField(default=None, sa_column=Column(Text))


class StepExecution(SQLModel, table=True):
    __tablename__ = "step_executions"

    id: str = SQLModelField(default_factory=lambda: str(uuid4()), primary_key=True)

    workflow_execution_id: str = SQLModelField(
        foreign_key="workflow_executions.id", index=True
    )

    agent_id: str = SQLModelField(index=True)

    a2a_task_id: Optional[str] = SQLModelField(default=None, index=True)

    status: StepExecutionStatus = SQLModelField(default=StepExecutionStatus.pending)

    retry_count: int = SQLModelField(default=0)

    output_data: Optional[dict[str, Any]] = SQLModelField(
        default=None, sa_column=Column(JSON)
    )

    created_at: datetime = SQLModelField(
        default_factory=datetime.now(timezone.utc), sa_column=Column(DateTime)
    )

    completed_at: Optional[datetime] = SQLModelField(
        default=None, sa_column=Column(DateTime)
    )

    error_message: Optional[str] = SQLModelField(default=None, sa_column=Column(Text))

class NodeOutput(BaseModel):
    nodename: Optional[str] = None
    value: Optional[NodeConfigValue] = None

@dataclass
class FullNodesOutput:
    """
    {
        "node": "node name",
        "value": "node output"
    }
    """

    context: list[NodeOutput]

    @property
    def last_output(self):
        if self.context:
            last = self.context[-1]
            return last
        
        return NodeOutput()

class NodeConfig(BaseModel):
    slug: Optional[str] = None
    label: Optional[str] = None
    value: NodeConfigValue = ""
    value_type: NodeConfigValueType = "string"
    example_value: NodeConfigValue = ""
    description: str
    from_conversation: bool = False
    use_previous_node_output: bool = False


@dataclass
class NodeConfigList:
    config_list: list[NodeConfig]
    config_dict: Optional[dict[str, NodeConfig]] = field(default_factory=dict)

    @property
    def uses_previous_node_output(self) -> bool:
        for config in self.config_list:
            if config.use_previous_node_output:
                return True
        return False

    def to_dict(self) -> dict[str, NodeConfig]:
        for item in self.config_list:
            self.config_dict[item.label] = item

        return self.config_dict
    
    def load_previous_output(self, node_input: NodeConfigValue):
        for config in self.config_list:
            # we'll need to change this line to something like "if (config.use_previous_node_output and config.node_id == target_node_id)"
            # where target_node_id will be the current node we are loading the previous output for
            # this current implementation will populate all nodes with use_previous_node_output = True with the same node_input, i dont think we're persisting the change but stillllll
            # No energy to refactor rn sha, not breaking anything yet
            if config.use_previous_node_output:
                if node_input: config.value = node_input

    def to_json(self, indent=0):
        return [cfg.model_dump() for cfg in self.config_list]
    

@dataclass 
class N8nNodeConfigList:
    config_list: list[dict[str, Any]]
    config_dict: Optional[dict[str, Any]] = field(default_factory=dict)

    @property
    def uses_previous_node_output(self) -> bool:
        return False
    
    def to_json(self, indent=0):
        return self.config_list

class ParamsCheck(BaseModel):
    should_change_parameters: bool
    operation: Optional[str] = None
    reason_for_changing_parameters: Optional[str] = None