"""
Helper classes for integration and message processing
Provides utility classes for common operations like integration fetching,
message sending, and task processing
"""

import os
import json
from uuid import uuid4
from enum import Enum
import datetime
from copy import deepcopy
from typing import Optional, Tuple, NamedTuple, Any, List, Union, Literal
from dataclasses import dataclass
from cachetools import TTLCache
from pydantic import BaseModel
from redis import Redis
from telex_queue_processor.models.orchestrator import Agent
from telex_queue_processor.config.structlogging import log
from telex_queue_processor.models.workflow_tree import (
    WorkflowTree,
)
from telex_queue_processor.models.orchestrator import WorkflowExecutionStatus

from telex_queue_processor.core.types.general_types import env_type
from telex_queue_processor.models.integrations import (
    Integration,
    AuthSettings,
    TelexStandardFormatModel,
    MessageType,
    BotProfile,
    DMTask,
)
from telex_queue_processor.core.cryptography.chachapoly import decrypt_api_key
from telex_queue_processor.models.orchestrator import Agent
from telex_queue_processor.queries.integrations import (
    fetch_org_id_by_dm_channel_id,
    fetch_agent_details_by_preshared_key,
    fetch_organisation_id_by_channel_id,
    fetch_channel_id_by_webhook_slug,
)
import telex_queue_processor.models.a2a as a2a
from telex_queue_processor.services.http_client import HttpClient
from telex_queue_processor.config.logger import logger
from telex_queue_processor.services.redis import redis_keys
from telex_queue_processor.core.database import DatabaseService

from telex_queue_processor.config.app_config import AppConfig
from minio import Minio
# from repositories.env import MINIO_ENDPOINT, MINIO_BUCKET_ACCESS_KEY, MINIO_BUKCET_SECRET_KEY

app_config = AppConfig()


class TargetURLType(Enum):
    DM = "dm"
    CHANNEL = "channel"
    WEBHOOK = "webhook"


class IntegrationManager:
    """Manages integration fetching and completion"""

    def __init__(
        self,
        db_service: DatabaseService,
        http_client: HttpClient,
        cache_ttl: int = 300,
        cache_maxsize: int = 10_000,
    ):
        self.http_client = http_client
        self.cache = TTLCache(maxsize=cache_maxsize, ttl=cache_ttl)
        self.logger = logger
        self.db_service = db_service

    def complete_integration_fetch(self, integration: Integration) -> Integration:
        """
        Complete integration fetch by retrieving data from json_url

        Args:
            integration: Integration object to complete

        Returns:
            Completed Integration object
        """
        try:
            res_json = None
            json_url = integration.json_url

            if json_url in self.cache:
                res_json = self.cache[json_url]
            else:
                http_res = self.http_client.get(json_url)
                if http_res.ok:
                    res_json = http_res.json()
                    self.cache[json_url] = res_json
                else:
                    self.logger.error(
                        f"Cannot retrieve integration json data either in cache or from url - {json_url}"
                    )
                    return integration

            data = res_json.get("data", {})

            integration.base_url = res_json.get("url")
            capabilities = json.dumps(res_json.get("capabilities", "{}"))
            integration.capabilities = a2a.AgentCapabilities.model_validate_json(
                capabilities
            )

            # old stuff
            integration.type = data.get("integration_type", None)
            integration.target_url = data.get("target_url", None)
            integration.tick_url = data.get("tick_url", None)
            integration.is_oauth = data.get("is_oauth", None)

            bot_profile_data = data.get("bot_profile", {})
            if bot_profile_data:
                integration.bot_profile = BotProfile(**bot_profile_data)

            if integration.setting_entry:
                integration.settings = (json.loads(integration.setting_entry)).get(
                    "settings", []
                )
                integration.auth_settings = (json.loads(integration.setting_entry)).get(
                    "auth_credentials",
                    AuthSettings(integration_auth_credentials="", telex_api_key=""),
                )

        except Exception as e:
            self.logger.error(f"An error occurred in complete_integration_fetch: {e}")
        finally:
            return integration

    def get_agent_details_from_api_key(self, api_key: str) -> Integration:
        """
        Get agent details from encrypted API key

        Args:
            api_key: Encrypted API key

        Returns:
            Integration object with agent details
        """

        agent_details = self.db_service.fetch_single_row(
            query=fetch_agent_details_by_preshared_key,
            model_class=Integration,
            params=(api_key,),
        )

        return agent_details


class MessageSender:
    """Handles sending messages to different channels"""

    def __init__(self, config: AppConfig, http_client=HttpClient, logger=None):
        self.http_client = http_client
        self.config = config
        self.logger = logger or globals()["logger"]

    def send_to_dm_channel(self, standard_msg: TelexStandardFormatModel, as_agent=True):
        """
        Send message to DM channel

        Args:
            standard_msg: Standard message format
        """
        try:
            target_url = URLManager.get_return_url(
                environment=self.config.app_env, url_type=TargetURLType.DM
            )

            if as_agent:
                standard_msg.user_id = None
                standard_msg.user_type = "bot"

            self.logger.info(
                f"Sending to dm channel with target url {target_url}"
            )
            res = self.http_client.post(target_url, data=standard_msg.model_dump_json())
            if not res.ok:
                raise Exception(f"{res.status_code}, {res.text}")
        except Exception as e:
            self.logger.error(f"Failed to send to DM channel: {e}")

    def send_to_telex_channel(
        self,
        standard_msg: TelexStandardFormatModel,
        agent_details: Integration = None,
    ):
        """
        Send message to Telex channel

        Args:
            standard_msg: Standard message format
            agent_details: Integration details for agent
        """
        try:
            target_url = URLManager.get_return_url(
                environment=self.config.app_env, url_type=TargetURLType.CHANNEL
            )

            send_as_webhook = standard_msg.event_name and standard_msg.status

            if not send_as_webhook:
                if standard_msg.user_id and standard_msg.type == MessageType.THREAD:
                    pass
                else:
                    standard_msg.type = MessageType.REGULAR
                    if agent_details and agent_details.bot_profile:
                        standard_msg.agent_name = agent_details.bot_profile.name
                    else:
                        # TODO: When restricting by webhooks, remove this
                        standard_msg.agent_name = "Bro Tenacious"

                    if standard_msg.reply and standard_msg.thread_id:
                        standard_msg.type = MessageType.THREAD

            res = self.http_client.post(target_url, data=standard_msg.model_dump_json())
            if not res.ok:
                raise Exception(f"status code: {res.status_code}, body {res.text}")

        except Exception as e:
            self.logger.error(f"Failed to send to telex channel: {e}")
        finally:
            return None
        
    def send_to_telex_channel_as_webhook(
        self,
        standard_msg: TelexStandardFormatModel
    ):
        """
        Send message to Telex channel

        Args:
            standard_msg: Standard message format
            agent_details: Integration details for agent
        """
        try:
            target_url = URLManager.get_classic_webhook_url(
                environment=self.config.app_env, channel_id=standard_msg.channel_id
            )

            res = self.http_client.post(target_url, data=standard_msg.model_dump_json())

            print(res.text)
            if not res.ok:
                raise Exception(f"status code: {res.status_code}, body {res.text}")

        except Exception as e:
            self.logger.error(f"Failed to send to telex channel: {e}")
        finally:
            return None

    def send_to_telex_channel_v2(
        self,
        standard_msg: TelexStandardFormatModel,
    ) -> None:
        try:
            target_url = URLManager.get_return_url(
                environment=self.config.app_env, url_type=TargetURLType.CHANNEL
            )

            standard_msg.type = MessageType.THREAD

            response = self.http_client.post(
                url=target_url, data=standard_msg.model_dump_json()
            )

            if not response.ok:
                raise Exception(
                    f"Status code: {response.status_code}, body: {response.text}"
                )

            return response.text

        except Exception as e:
            self.logger.error(f"Failed to send to Telex channel: {e}")


class URLManager:
    """Manages URL operations and transformations."""

    @staticmethod
    def _get_base_url(environment: env_type) -> str:
        if environment == "staging":
            return "https://api.staging.telex.im"
        elif environment == "production":
            return "https://api.telex.im"
        else:
            raise ValueError(f"Invalid environment: {environment}")

    @staticmethod
    def get_return_url(environment: env_type, url_type: TargetURLType) -> str:
        """
        Get target URL based on environment and type.

        Args:
            environment: The URL's environment.
            url_type: Type of target URL needed.

        Returns:
            Formatted target URL.
        """
        base_url = URLManager._get_base_url(environment)

        if url_type == TargetURLType.CHANNEL or url_type == TargetURLType.WEBHOOK:
            return f"{base_url}/api/v1/channels/backend-queue"
        elif url_type == TargetURLType.DM:
            return f"{base_url}/api/v1/dms/bot-dm-response"

        raise ValueError(f"Unsupported URL type: {url_type}")

    def get_classic_webhook_url(environment: env_type, channel_id: str) -> str:
        base_url = URLManager._get_base_url(environment)
        return f"{base_url}/v1/webhooks/{channel_id}/return"
        

    def get_webhook_url(environment: env_type, channel_id: str) -> str:
        """
        Constructs the webhook URL for receiving agent responses and otherwise.

        Args:
            environment (env_type): The current application environment (e.g., "staging", "production").
            channel_id (str): A the regular or dm channel id

        Returns:
            str: A fully qualified URL pointing to the appropriate webhook endpoint based on the environment.
        """
        prefix = "ping.staging" if environment == "staging" else "ping"
        return f"https://{prefix}.telex.im/v1/a2a/return/{channel_id}"

    def get_agent_push_notification_webhook_url(environment: env_type, channel_id: str) -> str:
        prefix = "ping.staging" if environment == "staging" else "ping"
        return f"https://{prefix}.telex.im/v1/a2a/webhooks/{channel_id}"  

    def get_workflow_webhook_url(environment: env_type, execution_id: str) -> str:
        """
        Constructs the webhook URL for receiving agent responses and otherwise.

        Args:
            environment (env_type): The current application environment (e.g., "staging", "production").
            execution_id (str): execution identifier of the workflow

        Returns:
            str: A fully qualified URL pointing to the appropriate webhook endpoint based on the environment.
        """
        prefix = "ping.staging" if environment == "staging" else "ping"
        return f"https://{prefix}.telex.im/v1/a2a/workflows/{execution_id}"


class ChannelManager:
    """Manages channel operations and mappings"""

    def __init__(self, db_service: DatabaseService, redis_client: Redis):
        self.redis_client = redis_client
        self.db_service = db_service

    def extract_channel_id(
        self, channel_id: str = None, webhook_slug: str = None
    ) -> Optional[str]:
        """
        Extract channel ID from channel_id or webhook_slug

        Args:
            channel_id: Direct channel ID
            webhook_slug: Webhook slug to resolve

        Returns:
            Channel ID if found
        """
        if channel_id:
            return channel_id

        if not webhook_slug:
            return None

        channel_id = self.redis_client.hget(
            redis_keys.webhook_to_channel_mapping, webhook_slug
        )

        if not channel_id:
            row = self.db_service.fetch_single_row(
                query=fetch_channel_id_by_webhook_slug, params=(webhook_slug,)
            )
            if row:
                channel_id = row.get("channel_id", None)
                self.redis_client.hset(
                    redis_keys.webhook_to_channel_mapping, webhook_slug, channel_id
                )

        return channel_id

    def get_organisation_id_from_channel_id(self, channel_id: str) -> Optional[str]:
        """
        Get organisation ID from channel ID

        Args:
            channel_id: Channel ID to lookup

        Returns:
            Organisation ID if found
        """
        # regular channel
        org_id = self.redis_client.hget(
            redis_keys.channel_id_org_id_mapping, channel_id
        )
        if org_id:
            return org_id

        result = self.db_service.fetch_single_row(
            fetch_organisation_id_by_channel_id, params=(channel_id,)
        )
        if result:
            organisation_id = result["organisation_id"]
            self.redis_client.hset(
                redis_keys.channel_id_org_id_mapping, channel_id, organisation_id
            )
            return organisation_id

        # dm channel
        result = self.db_service.fetch_single_row(
            fetch_org_id_by_dm_channel_id, params=(channel_id,)
        )
        if result:
            org_id = result["org_id"]
            self.redis_client.sadd(redis_keys.direct_message_channels, channel_id)
            return org_id

        return None

    def create_channel(self) -> str:
        channel_id = uuid4().hex
        self.redis_client.hset(redis_keys.direct_message_channels, channel_id, "active")
        return channel_id

    def _get_task_list_key(self, channel_id: str) -> str:
        return f"{redis_keys.channel_tasks_prefix}{channel_id}"

    def list_channels(self) -> List[str]:
        cursor = 0
        all_channels = []

        while True:
            cursor, channels = self.redis_client.sscan(
                redis_keys.direct_message_channels, cursor
            )
            all_channels.extend(channels)
            if cursor == 0:
                break

        return all_channels

    def add_task_to_channel(self, task: DMTask):
        if not task.channel_id:
            raise ValueError("DMTask must have a channel_id to be stored")
        key = self._get_task_list_key(task.channel_id)
        self.redis_client.lpush(key, task.model_dump_json())
        # self.redis_client.hset(redis_keys.direct_message_channels, task.channel_id, "active")

    def remove_task_from_channel(self, task: DMTask):
        """
        Remove a task from the channel's task list.

        Args:
            task: The DMTask object to be removed
        """
        if not task.channel_id:
            raise ValueError("DMTask must have a channel_id to be removed")

        key = self._get_task_list_key(task.channel_id)
        serialized_task = task.model_dump_json()

        self.redis_client.lrem(key, count=1, value=serialized_task)

    def get_channel_top_task(self, channel_id: str) -> DMTask | None:
        key = self._get_task_list_key(channel_id)
        raw = self.redis_client.lindex(key, 0)
        if raw:
            return DMTask.model_validate_json(raw)
        return None

    def update_task_in_channel(self, task: DMTask):
        if not task.channel_id:
            raise ValueError("DMTask must have a channel_id to be updated")
        key = self._get_task_list_key(task.channel_id)
        self.redis_client.lset(key, 0, task.model_dump_json())

    def list_tasks_in_channel(self, channel_id: str) -> list[DMTask]:
        key = self._get_task_list_key(channel_id)
        raw_tasks = self.redis_client.lrange(key, 0, -1)
        return [DMTask.model_validate_json(t) for t in raw_tasks]


class TaskManager:
    """Manages task processing and state handling"""

    def __init__(
        self,
        redis_client: Redis,
        channel_manager: ChannelManager,
        message_sender: MessageSender = None,
    ):
        self.redis_client = redis_client
        self.message_sender = message_sender or MessageSender()
        self.channel_manager = channel_manager

    def process_existing_tasks(
        self, tasks_key: str, return_url: str, standard_msg: TelexStandardFormatModel
    ) -> Tuple[Optional[str], Optional[DMTask], bool, Optional[str]]:
        """
        Process existing tasks from Redis queue and handle task state transitions.

        Args:
            tasks_key: Redis key for the task queue
            return_url: URL to send response back to
            standard_msg: Standard message format object

        Returns:
            tuple: (task_id, latest_task, should_return_early, early_return_message)
        """
        latest_task = DMTask.model_validate_json(self.redis_client.lpop(tasks_key))

        if latest_task.is_in_paused_state:
            task_id = latest_task.task_id
            return task_id, latest_task, False, None
        elif latest_task.is_in_blocking_state:
            self.channel_manager.add_task_to_channel(latest_task)
            standard_msg.state = latest_task.state
            standard_msg.message = f"<p style='color:orange'>Previous task is still {latest_task.state.value}. Please wait for it to complete before sending a new message.</p>"
            self.message_sender.send_to_dm_channel(standard_msg)
            return (
                None,
                None,
                True,
                f"Task is in blocking state: {latest_task.state.value}",
            )
        elif latest_task.state in a2a.terminal_task_state:
            self.channel_manager.add_task_to_channel(latest_task)
            return None, None, False, None
        else:
            self.channel_manager.add_task_to_channel(latest_task)
            return None, None, False, None


class DebugManager:
    """Manages debug command processing"""

    def __init__(
        self,
        redis_client: Redis,
        channel_manager: ChannelManager,
        message_sender: MessageSender = None,
    ):
        self.redis_client = redis_client
        self.message_sender = message_sender or MessageSender()
        self.channel_manager = channel_manager

    def handle_debug_command(
        self,
        message_text: str,
        debug_mode: int,
        dm_meta_key: str,
        standard_msg: TelexStandardFormatModel,
        latest_task: DMTask,
        tasks_key: str,
        return_url: str,
    ) -> Tuple[str, int, bool]:
        """
        Handle debug command processing.

        Args:
            message_text: The incoming message text
            debug_mode: Current debug mode (0 or 1)
            dm_meta_key: Redis key for DM metadata
            standard_msg: Standard message format model
            latest_task: Latest task object
            tasks_key: Redis key for tasks
            return_url: URL to send response to

        Returns:
            tuple: (modified_message_text, new_debug_mode, should_return_early)
        """
        if not message_text.strip().lower().startswith("!debug"):
            return message_text, debug_mode, False

        debug_command_parts = message_text.strip().split(maxsplit=1)
        has_extra_text = len(debug_command_parts) > 1

        new_debug_mode = int(not debug_mode)
        debug_status_text = "on" if new_debug_mode else "off"

        self.redis_client.hset(dm_meta_key, redis_keys.debug_mode, new_debug_mode)

        standard_msg.message = (
            f"""<p style="color:blue">Debug mode {debug_status_text}</p>"""
        )

        if not has_extra_text:
            if latest_task is not None:
                self.channel_manager.add_task_to_channel(latest_task)

            self.message_sender.send_to_dm_channel(standard_msg)

            return "", new_debug_mode, True
        else:
            return (
                debug_command_parts[1],
                new_debug_mode,
                False,
            )


class MessageParts(NamedTuple):
    joined_text: str
    text_parts: list[str]
    file_parts: list[a2a.FileContent]
    data_parts: list[dict]


@dataclass
class WorkflowUpdate:
    new_workflow_status: Optional[WorkflowExecutionStatus] = None
    next_step_name: Optional[str] = None
    trigger_next_step: bool = False
    current_a2a_task_id: Optional[str] = None

    def pause_workflow(self):
        self.new_workflow_status = WorkflowExecutionStatus.paused

    def resume_workflow(self):
        self.new_workflow_status = WorkflowExecutionStatus.running

    def set_workflow_as_pending(self):
        self.new_workflow_status = WorkflowExecutionStatus.pending



class ResponseManager:
    """Manages response handling for A2A communication"""

    def __init__(
        self, redis_client: Redis, db_service: DatabaseService, config: AppConfig
    ):
        self.redis_client = redis_client
        self.channel_manager = ChannelManager(
            redis_client=self.redis_client, db_service=db_service
        )
        self.config = config
        self.message_sender = MessageSender(http_client=HttpClient(), config=config)

    def _extract_message_parts(
        request: a2a.SendMessageRequest, mime_type_filter: Optional[list[str]] = None
    ) -> MessageParts:
        """
        Reusable function to extract text and file parts from a request.

        Args:
            request: The incoming message request
            mime_type_filter: Optional MIME type to filter files by (e.g., 'application/pdf')

        Returns:
            Tuple of (user_input_text, text_parts_list, file_parts_list)
        """
        text_parts = [
            part.text for part in request.params.message.parts if part.kind == "text"
        ]

        file_parts = [
            part.file
            for part in request.params.message.parts
            if part.kind == "file" and part.file.bytes
        ]

        data_parts = [
            part.data for part in request.params.message.parts if part.kind == "data"
        ]

        if mime_type_filter:
            file_parts = [
                part for part in file_parts if part.mimeType in mime_type_filter
            ]

        joined_text = "\n".join(text_parts)

        return MessageParts(joined_text, text_parts, file_parts, data_parts)
    
    def _extract_a2a_message_parts_from_task_response(
        response: a2a.SendMessageResponse, mime_type_filter: Optional[list[str]] = None
    ) -> MessageParts:
        """
        Reusable function to extract text and file parts from a response.

        Args:
            response: The incoming message response
            mime_type_filter: Optional MIME type to filter files by (e.g., 'application/pdf')

        Returns:
            Tuple of (user_input_text, text_parts_list, file_parts_list)
        """

        parts = []

        if isinstance(response.result, a2a.Task):
            for artifact in response.result.artifacts:
                parts.extend[artifact.parts]
        
        elif isinstance(response.result, a2a.Message):
            parts =response.result.parts


        text_parts = [
            part.text for part in parts if part.kind == "text"
        ]

        file_parts = [
            part.file
            for part in parts
            if part.kind == "file" and part.file.bytes
        ]

        data_parts = [
            part.data for part in parts if part.kind == "data"
        ]

        if mime_type_filter:
            file_parts = [
                part for part in file_parts if part.mimeType in mime_type_filter
            ]

        joined_text = "\n".join(text_parts)

        return MessageParts(joined_text, text_parts, file_parts, data_parts)

    def custom_text_for_status(self, task: a2a.Task):
        mapping = {
            a2a.TaskState.working: "Task is being worked on",
            a2a.TaskState.submitted: "Task has been submitted",
            a2a.TaskState.input_required: "Task requires additional input",
            a2a.TaskState.completed: "Task has completed",
            a2a.TaskState.canceled: "Task was cancelled",
            a2a.TaskState.failed: "Task failed",
            a2a.TaskState.rejected: "Task rejected",
            a2a.TaskState.auth_required: "Task requires additional auth",
            a2a.TaskState.unknown: "Task state is unknown",
        }

        return a2a.TextPart(text=mapping[task.status.state])
    
    def _extract_status_parts(self, task: a2a.Task) -> list:
        """Extract status parts from a task."""
        if task.status.message:
            return task.status.message.parts
        return [self.custom_text_for_status(task)]

    def _extract_artifact_parts(self, task: a2a.Task) -> list:
        """Extract parts from all artifacts in a task."""
        parts = []
        if task.artifacts:
            for artifact in task.artifacts:
                parts.extend(artifact.parts)
        return parts

    def preload_standard_msg_with_a2a_parts(
        self,
        send_message_response: a2a.SendMessageResponse,
        standard_msg: TelexStandardFormatModel,
        reset_existing_content: bool = False,
        create_deepcopy: bool = True
    ) -> TelexStandardFormatModel:
        status_parts = []
        parts = []

        if send_message_response.error:
            return standard_msg
        
        response = send_message_response.result

        if isinstance(response, a2a.Message):
            parts = response.parts
        elif isinstance(response, a2a.Task):
            artifact_parts = self._extract_artifact_parts(response)
            parts.extend(artifact_parts)
            
            if self.config.consider_a2a_status_parts:
                status_parts = self._extract_status_parts(response)

        return self.extract_media_and_text_parts(
            message_parts=parts,
            standard_msg=standard_msg,
            status_parts=status_parts,
            reset_existing_content=reset_existing_content,
            create_deepcopy=create_deepcopy
        )

    def get_workflow_update_from_a2a_response(
        self, *, a2a_response: a2a.SendMessageResponse, workflow_tree: WorkflowTree
    ) -> WorkflowUpdate:
        """
        Determines the appropriate workflow update based on an A2A task response.

        Examines the task status and current workflow position to decide whether
        the workflow should advance, complete, or remain unchanged.

        Returns:
            WorkflowUpdate: Suggested changes to the workflow execution.
        """
        result = a2a_response.result
        update = WorkflowUpdate()

        if not result or not isinstance(result, a2a.Task):
            return update

        log.info(
            "A2A response is a Task",
            status=a2a_response.result.status.state,
            is_terminal=a2a_response.result.status.is_terminal,
        )

        update.current_a2a_task_id = a2a_response.result.id

        if a2a_response.result.status.is_terminal:
            update.current_a2a_task_id = None # if terminal, task id won't matter anymore

            if a2a_response.result.status.state == a2a.TaskState.completed:
                next_node = workflow_tree.current_node.next_node

                log.info(
                    "Task completed",
                    current_node=workflow_tree.current_node.name,
                )

                if next_node:
                    update.next_step_name = next_node.name
                    update.trigger_next_step = True
                    log.info(
                        "Step completed; will trigger next step",
                        next_agent_id=update.next_step_name,
                    )

                else:
                    update.new_workflow_status = WorkflowExecutionStatus.completed
                    log.info("Workflow should be marked completed")

        elif a2a_response.result.status.is_paused:
            log.info("Task is paused", agent_id=workflow_tree.current_node.name)
            update.next_step_name = workflow_tree.current_node.name
            # update.pause_workflow()

        elif a2a_response.result.status.is_pending:
            log.info("Task is pending", agent_id=workflow_tree.current_node.name)
            update.set_workflow_as_pending()

        return update

    def add_part_to_standard_msg(
        self,
        standard_msg: TelexStandardFormatModel,
        part: a2a.Part,
        italic: bool = False,
    ):
        if part.kind == "text":
            text = f"<i>{part.text}</i>" if italic else part.text
            standard_msg.message += f"{text}<br />"
        elif part.kind == "file":
            standard_msg.media.append(
                {
                    "id": part.file.name,
                    "file_name": part.file.name,
                    "file_type": part.file.mimeType,
                    "mime_type": part.file.mimeType,
                    "file_link": part.file.uri,
                }
            )

        return standard_msg

    def extract_media_and_text_parts(
        self,
        *,
        message_parts: List[a2a.Part],
        status_parts: Optional[List[a2a.Part]] = None,
        standard_msg: TelexStandardFormatModel,
        reset_existing_content: bool = False,
        create_deepcopy: bool = False
    ) -> TelexStandardFormatModel:
        standard_msg = deepcopy(standard_msg) if create_deepcopy else standard_msg

        if not standard_msg.media:
            standard_msg.media = []

        if reset_existing_content:
            standard_msg.media = []
            standard_msg.message = ""

        standard_msg.message = standard_msg.message.strip()

        if status_parts:
            for part in status_parts:
                self.add_part_to_standard_msg(standard_msg, part, italic=True)

        for part in message_parts:
            self.add_part_to_standard_msg(standard_msg, part, italic=False)

        return standard_msg
    
    # def upload_files_to_minio(
    #     self,
    #     message_parts: List[a2a.Part],
    # ):

    #     minio_client = Minio(
    #         MINIO_ENDPOINT,
    #         access_key=MINIO_BUCKET_ACCESS_KEY,
    #         secret_key=MINIO_BUKCET_SECRET_KEY,
    #     )

    #     minio_client.fput_object(
    #         MINIO_BUCKET_NAME,
    #         destination_file,
    #         source_file,
    #     )

    #     image_url = f"https://media.tifi.tv/{MINIO_BUCKET_NAME}/{destination_file}"

    #     return image_url

    def handle_send_message_success_response(
        self,
        a2a_response: a2a.SendMessageResponse,
        standard_msg: TelexStandardFormatModel,
        latest_task: DMTask,
        tasks_key: str,
        debug_mode: bool,
        agent: Integration,
        return_url: str,
        channel_id: str,
        org_id: str,
        supports_push_notifications: Optional[bool] = None,
        is_dm_conversation=True,
    ):
        """Handle successful send message response"""
        result = a2a_response.result
        if isinstance(result, a2a.Task):
            task_state = result.status.state
            task_id = result.id

            standard_msg.state = task_state

            standard_msg = self.preload_standard_msg_with_a2a_parts(result, standard_msg)

            if debug_mode:
                standard_msg.message += (
                    f"<div><i>Current task state: {task_state}</i></div>"
                )

            if task_state not in a2a.terminal_task_state:
                print(f"Task is in {task_state} state")
                task_entry = DMTask(
                    task_id=task_id,
                    state=task_state,
                    agent=agent,
                    return_url=return_url,
                    channel_id=channel_id,
                    org_id=org_id,
                    supports_push_notification=(
                        supports_push_notifications
                        if supports_push_notifications
                        else False
                    ),
                ).model_dump_json()

            task = DMTask(
                task_id=task_id,
                state=task_state,
                agent=agent,
                return_url=return_url,
                channel_id=channel_id,
                org_id=org_id,
                supports_push_notification=(
                    supports_push_notifications
                    if supports_push_notifications
                    else False
                ),
            )
            self.channel_manager.add_task_to_channel(task)

        elif isinstance(result, a2a.Message):
            message_parts = result.parts
            standard_msg = self.extract_media_and_text_parts(
                message_parts=message_parts, standard_msg=standard_msg
            )

            if latest_task:
                self.channel_manager.add_task_to_channel(latest_task)

        if is_dm_conversation:
            self.message_sender.send_to_dm_channel(standard_msg)
        else:
            self.message_sender.send_to_telex_channel(standard_msg, agent)

    def handle_send_message_error_response(
        self,
        a2a_response: a2a.SendMessageResponse,
        standard_msg: TelexStandardFormatModel,
        latest_task: DMTask,
        tasks_key: str,
        return_url: str = None,
    ):
        """Handle error response from send message"""
        standard_msg.message += f"<p style='color:red'>{a2a_response.error.message}</p>"
        if isinstance(a2a_response.error.data, str):
            standard_msg.message += (
                f"<p style='color:red'>{a2a_response.error.data}</p>"
            )

        if latest_task:
            self.channel_manager.add_task_to_channel(latest_task)

        self.message_sender.send_to_dm_channel(standard_msg)


class LoggingManager:
    """Manages agent logging operations"""

    @staticmethod
    def agent_log_entry(channel_id: str, label: str, data: Any, agent: Optional[Integration] = None):
        """
        Create log entry for agent operations

        Args:
            channel_id: Channel ID for the log
            label: Label for the log entry
            data: Data to log
        """
        base_log_path = "logs/agent-logs"
        os.makedirs(base_log_path, exist_ok=True)
        log_file_path = os.path.join(base_log_path, f"{channel_id}.txt")

        timestamp = datetime.datetime.now().strftime("%Y-%m-%d %H:%M:%S")
        with open(log_file_path, "a+", encoding="utf-8") as file:
            file.write(f"========== {label} ({timestamp}) ==========\n")
            if agent:
                file.write(f"{agent.base_url}\n")
                
            if isinstance(data, str):
                file.write(data)
            else:
                file.write(json.dumps(data, indent=2, ensure_ascii=False))
            file.write("\n\n")

    @staticmethod
    def workflow_log_entry(
        channel_id: str,
        execution_id: str,
        label: Literal["initiation", "request", "immediate response", "webhook response", "n8n_a2a_request"],
        agent: Optional[Agent] = None,
        data: Optional[Any] = None,
    ):
        """
        Create log entry for workflow
        """

        base_log_path = "logs/workflow-logs"
        os.makedirs(base_log_path, exist_ok=True)
        log_file_path = os.path.join(base_log_path, f"{channel_id}.txt")

        timestamp = datetime.datetime.now().strftime("%Y-%m-%d %H:%M:%S")

        with open(log_file_path, "a+", encoding="utf-8") as file:
            file.write(
                f"========== {label.upper()} - ({timestamp}) ==========\n"
            )
            file.write(f"== Exection ID: {execution_id} ==\n")

            if agent:
                file.write(f"== {agent.name} - {agent.url} - ({agent.id}) ==\n")

            if isinstance(data, str):
                file.write(data)
            elif isinstance(data, BaseModel):
                file.write(data.model_dump_json(indent=4))
            else:
                file.write(json.dumps(data, indent=2, ensure_ascii=False))
            file.write("\n\n")
