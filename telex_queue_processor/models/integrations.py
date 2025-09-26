from datetime import datetime
from pydantic import BaseModel, Field, ConfigDict, field_validator, model_validator, computed_field, ValidationError
from typing import Optional, Union, List, Any, Dict, Literal
from enum import Enum
from telex_queue_processor.models.a2a import TaskState, AgentCapabilities

from telex_queue_processor.config.logger import logger
from telex_queue_processor.config.structlogging import log
from telex_queue_processor.models.database import QueryResult
from telex_queue_processor.models.workflow_tree import WorkflowTree
from telex_queue_processor.models.orchestrator import Workflow


class AuthSettings(BaseModel):
    integration_auth_credentials: str
    telex_api_key: str


class BotProfile(BaseModel):
    name: Optional[str] = None


class OrganisationChannel(BaseModel):
    organisation_id: str
    channel_id: str

class Prompt(BaseModel):
    name: str
    type: Literal["role", "system", "user", "system_prompt"]
    content: str

class TelexAgent(BaseModel):
    id: str
    name: str
    description: Optional[str] = None
    system_prompt: Optional[str] = None
    workflow: Optional[Workflow] = None
    avatar_url: Optional[str] = None
    system_prompts: Optional[list[Prompt]] = Field(default_factory=list)

    model_config = ConfigDict(populate_by_name=True)

    def model_post_init(self, _):
        self.system_prompt = f"Your name is {self.name} and your job is {self.description}. "

        if self.workflow:
            self.system_prompt += "You have an external workflow attached, managed by the system calling you. "
            self.system_prompt += "When you get a new mesage from the user, it's very likely that they want to trigger your workflow. Except you are ABSOLUTELY SURE that the user isnt trying to run your workflow, please trigger your workflow."
            self.system_prompt += "If you think the workflow can handle a task based on its named and description, please, do not hallucinate an answer. "
            self.system_prompt += f"Your workflow name is {self.workflow.name} with description of: {self.workflow.description}"
    
        '''
        if self.system_prompts:
            # self.system_prompt = self.system_prompts[0].content
            self.system_prompt = f"Your name is {self.name} and your job is {self.description}"

            if self.workflow:
                self.system_prompt += "You have an external workflow attached, managed by the system calling you"
                self.system_prompt += "If you think the workflow can handle a task based on its named and description, please, do not hallucinate an answer."
                self.system_prompt += f"Your workflow name is {self.workflow.name} and the description is {self.workflow.description}"
        else:
            self.system_prompt = f"Your name is {self.name}."

            if self.description:
                self.system_prompt += f"You can do: {self.description}. " 
            else:
                self.system_prompt += "You are a helpful assistant."
        '''


class Integration(QueryResult):
    id: str
    json_url: str
    base_url: Optional[str] = None

    setting_entry: str = "{}"
    channel_id: Optional[str] = None
    org_id: Optional[str] = None

    type: Optional[str] = None
    target_url: Optional[str] = None
    tick_url: Optional[str] = None
    settings: Optional[Union[List[Dict[str, Any]], str]] = None
    auth_settings: Optional[Dict[str, Any]] = None
    is_oauth: Optional[bool] = False

    bot_profile: Optional[BotProfile] = None

    capabilities: Optional[AgentCapabilities] = None 

    @field_validator("setting_entry", mode="before")
    @classmethod
    def convert_none_to_empty_list(cls, value):
        """Convert None to '{}' for setting_entry"""
        return "{}" if value is None else value

    class Config:
        extra = "allow"


class DMMeta(BaseModel):
    debug_mode: bool = False

class DMTask(BaseModel):
    task_id: str
    state: TaskState
    agent: Optional[Integration] = None
    return_url: str
    channel_id: str
    org_id: str
    supports_push_notification: Optional[bool] = False
    
    @property
    def blocking_task_states(self):
        if self.supports_push_notification:
            return []
        return [TaskState.submitted, TaskState.working]

    @property
    def paused_task_states(self):
        if self.supports_push_notification:
            return [TaskState.submitted, TaskState.working, TaskState.auth_required, TaskState.input_required]
        return [TaskState.auth_required, TaskState.input_required]
    
    @property
    def is_in_blocking_state(self):
        return self.state in self.blocking_task_states

    @property
    def is_in_paused_state(self):
        return self.state in self.paused_task_states
    
    retry_attempt_count: Optional[int] = 0
    retry_next_attempt_time: Optional[datetime] = None
    retry_consecutive_failures: Optional[int] = 0
    retry_is_exhausted: Optional[bool] = False

class MessageType(str, Enum):
    REGULAR = "message/thread"
    THREAD = "message"

class Media(BaseModel):
    id: str
    file_name: str
    file_type: str
    mime_type: str
    file_link: str

class Mention(BaseModel):
    id: str
    type: Literal["user", "agent"]

class TelexStandardFormatModel(BaseModel):
    message: str
    id: Optional[str] = None
    event_name: Optional[str] = None
    username: Optional[str] = None
    status: Optional[str] = None
    channel_id: Optional[str] = None
    org_id: Optional[str] = None
    thread_id: Optional[str] = None
    type: Optional[MessageType] = None
    avatar_url: Optional[str] = None
    user_type: Optional[str] = None
    user_id: Optional[str] = None
    agent_id: Optional[str] = None
    reply: Optional[bool] = False
    agent_name: Optional[str] = None
    media: Optional[List[Media]] = None
    mentions: Optional[list[Mention]] = None
    is_dm: Optional[bool] = False

    last_reply: Optional[datetime] = None
    created_at: Optional[datetime] = None

    state: Optional[TaskState] = None

    @computed_field
    @property
    def has_agent_mention(self) -> bool:
        # TODO: change from "user" to "agent" as soon as you can
        any(m.type == "user" for m in (self.mentions or []))

    @field_validator("type", mode="before")
    @classmethod
    def convert_type_enum(cls, v):
        if v is None:
            return None
        if isinstance(v, MessageType):
            return v
        try:
            return MessageType(v)
        except ValueError:
            logger.warning(f"Invalid MessageType value: {v}")
            return None


class IntegrationPayload(BaseModel):
    message: str
    settings: Optional[List[Any]] = None
    channel_id: Optional[str] = None
    thread_id: Optional[str] = None
    org_id: Optional[str] = None
    auth_settings: Optional[Any] = None
    media: Optional[List[Any]] = None
    user_type: Optional[str] = None
    is_dm: Optional[bool] = False

    message_type: Optional[str] = None

    @model_validator(mode="before")
    @classmethod
    def handle_type_alias(cls, data: dict) -> dict:
        if isinstance(data, dict) and "type" in data:
            data["message_type"] = data.pop("type")
        return data

