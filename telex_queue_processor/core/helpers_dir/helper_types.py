"""
Helper types and enums for integration and message processing
"""

from uuid import uuid4
from enum import Enum
from typing import NamedTuple, Optional
from dataclasses import dataclass
import telex_queue_processor.models.a2a as a2a
from telex_queue_processor.models.orchestrator import WorkflowExecutionStatus
from telex_queue_processor.models.integrations import (
    TelexStandardFormatModel,
    Integration,
    DMTask,
    TelexAgent,
)
from telex_queue_processor.models.orchestrator import Workflow, WorkflowNode


class TargetURLType(Enum):
    DM = "dm"
    CHANNEL = "channel"
    WEBHOOK = "webhook"


class MessageParts(NamedTuple):
    joined_text: str
    text_parts: list[str]
    file_parts: list[a2a.FileContent]
    data_parts: list[dict]


@dataclass
class WorkflowUpdate:
    new_status: Optional[WorkflowExecutionStatus] = None
    next_step_id: Optional[str] = None
    trigger_next_step: bool = False
    current_task_id: Optional[str] = None


@dataclass
class BaseContext:
    standard_msg: TelexStandardFormatModel
    tasks_key: str
    return_url: str
    latest_task: Optional[DMTask] = None
    agent: Optional[TelexAgent] = None
    debug_mode: int = 0


@dataclass
class ExistingTaskProcessingResult:
    task_id: Optional[str] = None
    latest_task: Optional[str] = None
    should_return_early: bool = False
    early_return_message: Optional[str] = None


@dataclass(kw_only=True)
class HandleDebugCommandReturn:
    remaining_message: str = ""
    new_debug_mode: int
    should_return_early: bool
    early_return_message: Optional[str] = None


@dataclass(kw_only=True)
class DMContext(BaseContext):
    channel_id: str
    agent_id: str
    org_id: Optional[str]
    dm_meta_key: str
    task_id: Optional[str] = None
    context_id: Optional[str] = None
    message_text: str = ""

    def set_message(self, message_text: str, created_at=None):
        self.standard_msg.message = message_text
        self.message_text = message_text

        if created_at:
            self.standard_msg.created_at = created_at

    def set_thread_id(self, thread_id):
        self.standard_msg.thread_id = thread_id

    def append_message(self, text: str):
        self.standard_msg.message += text

    @classmethod
    def create_new(self):
        """
        Create a new DMContext based on this one but reset message-specific fields.
        Performs a deep copy of standard_msg and clears common message/thread/timestamp fields
        if they exist on the model.
        """
        new_standard_msg = TelexStandardFormatModel(message="")

        dummy_workflow = Workflow(
            name="dummy workflow",
            nodes=[
                WorkflowNode(
                    id=str(uuid4()), name="dummy workflow node", type="a2a/dummy-workflow"
                )
            ],
        )

        return DMContext(
            channel_id=str(uuid4()),
            org_id=str(uuid4()),
            agent_id=str(uuid4()),
            dm_meta_key=str(uuid4()),
            standard_msg=new_standard_msg,
            agent=TelexAgent(id=str(uuid4()), name="dummy agent", workflow=dummy_workflow),
            tasks_key="dummy_key",
            return_url="https://api.dummy.io",
            message_text="",
        )


@dataclass(kw_only=True)
class ResponseContext(BaseContext):
    a2a_response: a2a.SendMessageResponse
    channel_id: str
    org_id: str
    is_dm_conversation: bool = True
    supports_push_notifications: Optional[bool] = None

    @classmethod
    def from_dm(cls, dm: DMContext, *, a2a_response: a2a.SendMessageResponse):
        return cls(
            channel_id=dm.channel_id,
            org_id=dm.org_id,
            standard_msg=dm.standard_msg,
            tasks_key=dm.tasks_key,
            return_url=dm.return_url,
            latest_task=dm.latest_task,
            agent=dm.agent,
            debug_mode=dm.debug_mode,
            is_dm_conversation=True,
            supports_push_notifications=None,  # or derive from dm if available
            a2a_response=a2a_response,
        )


@dataclass
class DebugContext:
    """Context for debug command processing"""

    message_text: str
    debug_mode: int
    dm_meta_key: str
    standard_msg: TelexStandardFormatModel
    latest_task: Optional[DMTask]
    tasks_key: str
    return_url: str

    @classmethod
    def from_dm(cls, dm: DMContext) -> "DebugContext":
        return cls(
            message_text=dm.message_text,
            debug_mode=dm.debug_mode,
            dm_meta_key=dm.dm_meta_key,
            standard_msg=dm.standard_msg,
            latest_task=dm.latest_task,
            tasks_key=dm.tasks_key,
            return_url=dm.return_url,
        )


@dataclass
class AgentRequestContext:
    """Context for agent communication"""

    agent: Integration
    rpc_request: a2a.SendMessageRequest
    is_streaming: bool = False
