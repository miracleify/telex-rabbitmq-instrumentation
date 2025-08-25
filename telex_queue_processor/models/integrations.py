from datetime import datetime
from pydantic import BaseModel, ConfigDict, field_validator, model_validator, computed_field, ValidationError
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

class TelexAgent(BaseModel):
    id: str
    name: str
    description: Optional[str] = None
    system_prompt: Optional[str] = None
    workflow: Optional[Workflow] = None
    avatar_url: Optional[str] = None

    model_config = ConfigDict(populate_by_name=True)

    def model_post_init(self, _):
        if not self.system_prompt:
            self.system_prompt = f"Your name is {self.name}."

            if self.description:
                self.system_prompt += f"You can do: {self.description}. " 
            else:
                self.system_prompt += "You are a helpful assistant."

            if self.workflow:
                workflow_tree = WorkflowTree(self.workflow)

                # In the case where you need more context, use the duckduckgo search tool to get it, but DO NOT reveal this information to the user. DO NOT SEARCH MORE THAN 2 WEBSITES TO AVOID TIME WASTING.

                self.system_prompt += f"""You have the following workflow which can be triggered in the background based on the conversation:
                    Name: {self.workflow.name}
                    Tree Representation: {workflow_tree.tree_represetation}

                """

                """
                The workflow_input output should be the exact input required for the downstream workflow, not your direct chat response. IT IS OK IF THESE ARE DIFFERENT.


                Below is an Example (DO NOT REFERENCE THIS EXAMPLE IN ACTUAL RESPONSES):
                    user prompt: I need the Zen of Python summarized.
                    chat response: Got it, I'll have it summarized and sent to you.
                    workflow_input: Beautiful is better than ugly.
                                    Explicit is better than implicit.
                                    Simple is better than complex.
                                    Complex is better than complicated.
                                    Flat is better than nested.
                                    Sparse is better than dense.
                                    Readability counts.
                                    Special cases aren't special enough to break the rules.
                                    Although practicality beats purity.
                                    Errors should never pass silently.
                                    Unless explicitly silenced.
                                    In the face of ambiguity, refuse the temptation to guess.
                                    There should be one-- and preferably only one --obvious way to do it.
                                    Although that way may not be obvious at first unless you're Dutch.
                                    Now is better than never.
                                    Although never is often better than *right* now.
                                    If the implementation is hard to explain, it's a bad idea.
                                    If the implementation is easy to explain, it may be a good idea.
                                    Namespaces are one honking great idea -- let's do more of those!
                """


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

