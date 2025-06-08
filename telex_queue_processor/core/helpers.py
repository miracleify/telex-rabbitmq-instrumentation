"""
Helper classes for integration and message processing
Provides utility classes for common operations like integration fetching,
message sending, and task processing
"""

import os
import json
from enum import Enum
import datetime
from typing import Optional, Tuple, Dict, Any
from cachetools import TTLCache
from redis import Redis

from telex_queue_processor.models.integrations import (
    Integration,
    AuthSettings,
    TelexStandardFormatModel,
    MessageType,
    BotProfile,
    DMTask,
    blocking_task_state,
    paused_task_state,
)
from dotenv import load_dotenv
from telex_queue_processor.core.cryptography.chachapoly import decrypt_api_key
from telex_queue_processor.queries.integrations import (
    fetch_org_id_by_dm_channel_id,
    fetch_agent_details_by_agent_and_org_id,
    fetch_organisation_id_by_channel_id,
    fetch_channel_id_by_webhook_slug,
)
import telex_queue_processor.models.a2a as a2a
from telex_queue_processor.core.database import fetch_single_row
from telex_queue_processor.services.custom_requests import http
from telex_queue_processor.config.logger import logger
from telex_queue_processor.services.redis import redis_keys
from telex_queue_processor.config.app_config import AppConfig

app_config = AppConfig()

class TargetURLType(Enum):
    DM = "dm"
    CHANNEL = "channel"
    WEBHOOK = "webhook"


class IntegrationManager:
    """Manages integration fetching and completion"""
    
    def __init__(self, http_client=None, cache_ttl: int = 300, cache_maxsize: int = 10_000):
        self.http_client = http_client or http
        self.cache = TTLCache(maxsize=cache_maxsize, ttl=cache_ttl)
        self.logger = logger
    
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
        telex_encryption_key = app_config.telex_encryption_key
        org_id_partial, agent_id_partial = decrypt_api_key(api_key, telex_encryption_key)

        if not agent_id_partial:
            return None

        agent_id = f"%{agent_id_partial}"
        org_id = f"%{org_id_partial}"

        agent_details = fetch_single_row(
            query=fetch_agent_details_by_agent_and_org_id,
            model_class=Integration,
            params=(agent_id, org_id),
        )

        if agent_details:
            agent_details = self.complete_integration_fetch(agent_details)

        return agent_details


class MessageSender:
    """Handles sending messages to different channels"""
    
    def __init__(self, http_client=None, logger=None):
        self.http_client = http_client or http
        self.logger = logger or globals()['logger']
    
    def send_to_dm_channel(self, target_url: str, standard_msg: TelexStandardFormatModel):
        """
        Send message to DM channel
        
        Args:
            target_url: Target URL for the message
            standard_msg: Standard message format
        """
        try:
            target_url = URLManager.get_target_url(target_url, url_type=TargetURLType.DM)
            self.logger.info(
                f"Sending to dm channel with target url {target_url} and json {standard_msg.model_dump()}"
            )
            res = self.http_client.post(target_url, data=standard_msg.model_dump_json())
            if not res.ok:
                raise Exception(f"{res.status_code}, {res.text}")
        except Exception as e:
            self.logger.error(f"Failed to send to DM channel: {e}")

    def send_to_telex_channel(
        self,
        target_url: str,
        standard_msg: TelexStandardFormatModel,
        agent_details: Integration = None,
    ):
        """
        Send message to Telex channel
        
        Args:
            target_url: Target URL for the message
            standard_msg: Standard message format
            agent_details: Integration details for agent
        """
        try:
            if not target_url:
                self.logger.error(
                    f"Failed to send to Telex channel {standard_msg.channel_id}. Target URL is missing."
                )
                return None

            send_as_webhook = standard_msg.event_name and standard_msg.status

            if not send_as_webhook:
                if standard_msg.user_id and standard_msg.type == MessageType.THREAD:
                    pass
                else:
                    standard_msg.type = MessageType.REGULAR
                    if agent_details:
                        standard_msg.agent_name = agent_details.bot_profile.name
                    else:
                        # TODO: When restricting by webhooks, remove this
                        standard_msg.agent_name = standard_msg.username
                    target_url = URLManager.get_target_url(target_url, TargetURLType.CHANNEL)

                    if standard_msg.reply and standard_msg.thread_id:
                        standard_msg.type = MessageType.THREAD

            res = self.http_client.post(target_url, data=standard_msg.model_dump_json())
            if not res.ok:
                raise Exception(f"status code: {res.status_code}, body {res.text}")

        except Exception as e:
            self.logger.error(f"Failed to send to telex channel: {e}")
        finally:
            return None


class URLManager:
    """Manages URL operations and transformations"""
    
    @staticmethod
    def get_target_url(return_url: str, url_type: TargetURLType = TargetURLType.WEBHOOK) -> str:
        """
        Get target URL based on type
        
        Args:
            return_url: Base return URL
            url_type: Type of target URL needed
            
        Returns:
            Formatted target URL
        """
        host_and_server = return_url.split("telex.im")[0]

        if url_type == TargetURLType.WEBHOOK:
            return return_url

        if url_type == TargetURLType.CHANNEL:
            return_url = host_and_server + "telex.im/api/v1/channels/backend-queue"

        elif url_type == TargetURLType.DM:
            return_url = host_and_server + "telex.im/api/v1/dms/bot-dm-response"

        return return_url


class ChannelManager:
    """Manages channel operations and mappings"""
    
    def __init__(self, redis_client: Redis = None):
        if redis_client is not None:
            self.redis_client = redis_client
        else:
            config = AppConfig.load()
            self.redis_client = RedisService(config).get_client()
    
    def extract_channel_id(self, channel_id: str = None, webhook_slug: str = None) -> Optional[str]:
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

        channel_id = self.redis_client.hget(redis_keys.webhook_to_channel_mapping, webhook_slug)

        if not channel_id:
            row = fetch_single_row(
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
        org_id = self.redis_client.hget(redis_keys.channel_id_org_id_mapping, channel_id)
        if org_id:
            return org_id

        result = fetch_single_row(fetch_organisation_id_by_channel_id, params=(channel_id,))
        if result:
            organisation_id = result["organisation_id"]
            self.redis_client.hset(
                redis_keys.channel_id_org_id_mapping, channel_id, organisation_id
            )
            return organisation_id

        # dm channel
        result = fetch_single_row(fetch_org_id_by_dm_channel_id, params=(channel_id,))
        if result:
            org_id = result["org_id"]
            self.redis_client.sadd(redis_keys.direct_message_channels, channel_id)
            return org_id

        return None


class TaskManager:
    """Manages task processing and state handling"""
    
    def __init__(self, redis_client: Redis = None, message_sender: MessageSender = None):
        self.redis_client = redis_client or get_redis_client()
        self.message_sender = message_sender or MessageSender()
    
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

        if latest_task.state in paused_task_state(latest_task):
            task_id = latest_task.task_id
            return task_id, latest_task, False, None
        elif latest_task.state in blocking_task_state(latest_task):
            self.redis_client.lpush(tasks_key, latest_task.model_dump_json())
            standard_msg.state = latest_task.state
            standard_msg.message = f"<p style='color:orange'>Previous task is still {latest_task.state.value}. Please wait for it to complete before sending a new message.</p>"
            self.message_sender.send_to_dm_channel(return_url, standard_msg)
            return None, None, True, f"Task is in blocking state: {latest_task.state.value}"
        elif latest_task.state in a2a.terminal_task_state:
            self.redis_client.lpush(tasks_key, latest_task.model_dump_json())
            return None, None, False, None
        else:
            self.redis_client.lpush(tasks_key, latest_task.model_dump_json())
            return None, None, False, None


class DebugManager:
    """Manages debug command processing"""
    
    def __init__(self, redis_client: Redis = None, message_sender: MessageSender = None):
        self.redis_client = redis_client or get_redis_client()
        self.message_sender = message_sender or MessageSender()
    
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
                self.redis_client.lpush(tasks_key, latest_task.model_dump_json())

            self.message_sender.send_to_dm_channel(return_url, standard_msg)

            return "", new_debug_mode, True
        else:
            return (
                debug_command_parts[1],
                new_debug_mode,
                False,
            )


class ResponseManager:
    """Manages response handling for A2A communication"""
    
    def __init__(self, redis_client: Redis = None):
        self.redis_client = redis_client or get_redis_client()
    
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
        supports_push_notifications: Optional[bool] = None
    ):
        """Handle successful send message response"""
        result = a2a_response.result
        if isinstance(result, a2a.Task):
            task_state = result.status.state
            task_id = result.id

            standard_msg.state = task_state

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
                    supports_push_notification=supports_push_notifications if supports_push_notifications else False 
                ).model_dump_json()

                score = (datetime.datetime.now(datetime.timezone.utc)).timestamp()
                self.redis_client.zadd(redis_keys.task_list, {task_entry: score})

            if result.status.message:
                standard_msg.media = []
                for part in result.status.message.parts:
                    if part.kind == "text":
                        standard_msg.message += part.text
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

            task = DMTask(
                task_id=task_id,
                state=task_state,
                agent=agent,
                return_url=return_url,
                channel_id=channel_id,
                org_id=org_id,
                supports_push_notification=supports_push_notifications if supports_push_notifications else False 
            )
            self.redis_client.lpush(tasks_key, task.model_dump_json())

        elif isinstance(result, a2a.Message):
            standard_msg.media = []
            message_parts = result.parts
            for part in message_parts:
                if part.kind == "text":
                    standard_msg.message += part.text
                elif part.kind == "file":
                    standard_msg.media = [
                        {
                            "id": part.file.name,
                            "file_name": part.file.name,
                            "file_type": part.file.mimeType,
                            "mime_type": part.file.mimeType,
                            "file_link": part.file.uri,
                        }
                    ]

            if latest_task is not None:
                self.redis_client.lpush(tasks_key, latest_task.model_dump_json())

    def handle_send_message_error_response(
        self,
        a2a_response: a2a.SendMessageResponse,
        standard_msg: TelexStandardFormatModel,
        latest_task: DMTask,
        tasks_key: str,
    ):
        """Handle error response from send message"""
        standard_msg.message += f"<p style='color:red'>{a2a_response.error.message}</p>"
        if isinstance(a2a_response.error.data, str):
            standard_msg.message += f"<p style='color:red'>{a2a_response.error.data}</p>"

        if latest_task is not None:
            self.redis_client.lpush(tasks_key, latest_task.model_dump_json())


class LoggingManager:
    """Manages agent logging operations"""
    
    @staticmethod
    def agent_log_entry(channel_id: str, label: str, data: Any):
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
            if isinstance(data, str):
                file.write(data)
            else:
                file.write(json.dumps(data, indent=2, ensure_ascii=False))
            file.write("\n\n")


# Convenience functions that maintain backward compatibility
def complete_integration_fetch(integration: Integration) -> Integration:
    """Backward compatibility wrapper"""
    manager = IntegrationManager()
    return manager.complete_integration_fetch(integration)


def send_to_dm_channel(target_url: str, standard_msg: TelexStandardFormatModel):
    """Backward compatibility wrapper"""
    sender = MessageSender()
    return sender.send_to_dm_channel(target_url, standard_msg)


def send_to_telex_channel(target_url: str, standard_msg: TelexStandardFormatModel, agent_details: Integration = None):
    """Backward compatibility wrapper"""
    sender = MessageSender()
    return sender.send_to_telex_channel(target_url, standard_msg, agent_details)


def extract_channel_id(channel_id: str = None, webhook_slug: str = None) -> Optional[str]:
    """Backward compatibility wrapper"""
    manager = ChannelManager()
    return manager.extract_channel_id(channel_id, webhook_slug)


def get_organisation_id_from_channel_id(channel_id: str) -> Optional[str]:
    """Backward compatibility wrapper"""
    manager = ChannelManager()
    return manager.get_organisation_id_from_channel_id(channel_id)


def get_agent_details_from_api_key(api_key: str) -> Integration:
    """Backward compatibility wrapper"""
    manager = IntegrationManager()
    return manager.get_agent_details_from_api_key(api_key)


def handle_debug_command(
    message_text: str,
    debug_mode: int,
    dm_meta_key: str,
    redis_client: Redis,
    standard_msg: TelexStandardFormatModel,
    latest_task: DMTask,
    tasks_key: str,
    return_url: str,
) -> Tuple[str, int, bool]:
    """Backward compatibility wrapper"""
    manager = DebugManager(redis_client)
    return manager.handle_debug_command(
        message_text, debug_mode, dm_meta_key, standard_msg, latest_task, tasks_key, return_url
    )


def process_existing_tasks(
    tasks_key: str, return_url: str, standard_msg: TelexStandardFormatModel
) -> Tuple[Optional[str], Optional[DMTask], bool, Optional[str]]:
    """Backward compatibility wrapper"""
    manager = TaskManager()
    return manager.process_existing_tasks(tasks_key, return_url, standard_msg)


def handle_send_message_success_response(
    a2a_response: a2a.SendMessageResponse,
    standard_msg: TelexStandardFormatModel,
    latest_task: DMTask,
    tasks_key: str,
    debug_mode: bool,
    agent: Integration,
    return_url: str,
    channel_id: str,
    org_id: str,
    supports_push_notifications: Optional[bool] = None
):
    """Backward compatibility wrapper"""
    manager = ResponseManager()
    return manager.handle_send_message_success_response(
        a2a_response, standard_msg, latest_task, tasks_key, debug_mode,
        agent, return_url, channel_id, org_id, supports_push_notifications
    )


def handle_send_message_error_response(
    a2a_response: a2a.SendMessageResponse,
    standard_msg: TelexStandardFormatModel,
    latest_task: DMTask,
    tasks_key: str,
):
    """Backward compatibility wrapper"""
    manager = ResponseManager()
    return manager.handle_send_message_error_response(a2a_response, standard_msg, latest_task, tasks_key)


def agent_log_entry(channel_id: str, label: str, data: Any):
    """Backward compatibility wrapper"""
    LoggingManager.agent_log_entry(channel_id, label, data)


def get_target_url(return_url: str, url_type: TargetURLType = TargetURLType.WEBHOOK) -> str:
    """Backward compatibility wrapper"""
    return URLManager.get_target_url(return_url, url_type)


# Main execution for testing
if __name__ == "__main__":
    integration_manager = IntegrationManager()
    
    integration_a = Integration(
        channel_id="",
        json_url="https://profanity-checker-omega.vercel.app/api/integration",
    )
    integration_b = Integration(
        channel_id="", 
        json_url="https://fakeintegration.com/integration.json"
    )

    integration_manager.complete_integration_fetch(integration_a)
    integration_manager.complete_integration_fetch(integration_b)

    print(integration_a, integration_b)