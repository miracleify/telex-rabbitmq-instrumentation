"""
Direct Message Processor
Handles processing of direct messages to agents
"""

from uuid import uuid4
from bs4 import BeautifulSoup
from redis import Redis
from typing import Dict, Any, Optional, Tuple

from telex_queue_processor.config.logger import logger
from telex_queue_processor.shared.exceptions import (
    MessageProcessingError,
    AgentNotFoundError,
)
from telex_queue_processor.config.structlogging import log
from telex_queue_processor.models.integrations import (
    TelexStandardFormatModel,
    DMTask,
    Integration,
)
from telex_queue_processor.models import a2a
from telex_queue_processor.core.database import DatabaseService
from telex_queue_processor.services.redis import redis_keys
from telex_queue_processor.services.http_client import HttpClient
import telex_queue_processor.queries.integrations as queries
from telex_queue_processor.core.helpers import (
    IntegrationManager,
    MessageSender,
    TaskManager,
    DebugManager,
    ResponseManager,
    ChannelManager,
    LoggingManager,
    URLManager
)


class DMProcessor:
    """Processes direct messages to agents"""

    def __init__(
        self,
        redis_client: Redis,
        db_service: DatabaseService,
        http_client: HttpClient,
        channel_manager: ChannelManager,
        integration_manager: IntegrationManager,
        config,
        logger,
    ):
        self.redis_client = redis_client
        self.http_client = http_client
        self.config = config
        self.logger = logger

        self.integration_manager = integration_manager
        self.message_sender = MessageSender(
            http_client=http_client, config=config, logger=logger
        )
        self.task_manager = TaskManager(
            redis_client=redis_client,
            channel_manager=channel_manager,
            message_sender=self.message_sender,
        )
        self.debug_manager = DebugManager(
            redis_client=redis_client,
            channel_manager=channel_manager,
            message_sender=self.message_sender,
        )
        self.response_manager = ResponseManager(
            redis_client=redis_client, db_service=db_service, config=self.config
        )
        self.db_service = db_service

    def process_direct_message(self, data: Dict[str, Any]) -> str:
        """
        Process a direct message to an agent

        Args:
            data: DM data containing channel_id, agent_id, message_content, etc.

        Returns:
            Success message
        """
        try:
            # Extract basic data
            channel_id = data.get("channel_id")
            return_url = data.get("return_url")
            agent_id = data.get("agent_id")
            org_id = data.get("org_id")

            if not channel_id or not agent_id:
                raise MessageProcessingError(
                    "Missing required fields: channel_id or agent_id"
                )

            # Create standard message format
            standard_msg = TelexStandardFormatModel(**data.get("message_content", {}))
            standard_msg.org_id = org_id
            standard_msg.is_dm = True

            # Mark channel as DM channel
            self.redis_client.sadd(redis_keys.direct_message_channels, channel_id)
            # Set up Redis keys
            tasks_key = redis_keys.channel_tasks_prefix + channel_id
            dm_meta_key = redis_keys.channel_meta_prefix + channel_id

            # Process existing tasks if any
            task_id, latest_task, should_return_early, early_return_message = (
                self._handle_existing_tasks(tasks_key, return_url, standard_msg)
            )

            if should_return_early:
                return early_return_message

            # Get debug mode
            debug_mode = 0
            if self.redis_client.exists(dm_meta_key):
                debug_mode = int(
                    self.redis_client.hget(dm_meta_key, redis_keys.debug_mode)
                )
            print("debug mode", debug_mode)
            # Fetch agent details
            agent = self._fetch_agent_details(agent_id, org_id)
            if not agent:
                raise AgentNotFoundError(f"No agent found for agent_id: {agent_id}")

            # Process message text and handle debug commands
            message_text, debug_mode, should_return_early = self._process_message_text(
                standard_msg,
                debug_mode,
                dm_meta_key,
                latest_task,
                tasks_key,
                return_url,
            )

            if should_return_early:
                return f"Turned {'on' if debug_mode else 'off'} debug mode"

            # Send message to agent
            return self._send_message_to_agent(
                agent,
                message_text,
                channel_id,
                task_id,
                standard_msg,
                tasks_key,
                debug_mode,
                return_url,
                org_id,
            )

        except Exception as e:
            self.logger.error(f"Error processing direct message: {e}")
            raise MessageProcessingError(f"Failed to process direct message: {str(e)}")

    def _handle_existing_tasks(
        self, tasks_key: str, return_url: str, standard_msg: TelexStandardFormatModel
    ) -> Tuple[Optional[str], Optional[DMTask], bool, Optional[str]]:
        """Handle existing tasks in the queue"""
        if not self.redis_client.exists(tasks_key):
            return None, None, False, None

        return self.task_manager.process_existing_tasks(
            tasks_key, return_url, standard_msg
        )

    def _fetch_agent_details(self, agent_id: str, org_id: Optional[str]):
        """Fetch agent details from database"""
        query = (
            queries.fetch_agent_details_by_agent_and_org_id
            if org_id
            else queries.fetch_agent_details
        )
        params = (agent_id, org_id) if org_id else (agent_id,)

        log.info("params for single agent fetch are", params=params)

        agent_details = self.db_service.fetch_single_row(
            query=query,
            model_class=Integration,
            params=params,
        )

        if agent_details:
            return self.integration_manager.complete_integration_fetch(
                integration=agent_details
            )
        return None

    def _process_message_text(
        self,
        standard_msg: TelexStandardFormatModel,
        debug_mode: int,
        dm_meta_key: str,
        latest_task: Optional[DMTask],
        tasks_key: str,
        return_url: str,
    ) -> Tuple[str, int, bool]:
        """Process message text and handle debug commands"""
        soup = BeautifulSoup(standard_msg.message, "html.parser")
        message_text = soup.get_text()
        standard_msg.message = ""

        return self.debug_manager.handle_debug_command(
            message_text,
            debug_mode,
            dm_meta_key,
            standard_msg,
            latest_task,
            tasks_key,
            return_url,
        )

    def _send_message_to_agent(
        self,
        agent: Integration,
        message_text: str,
        channel_id: str,
        task_id: Optional[str],
        standard_msg: TelexStandardFormatModel,
        tasks_key: str,
        debug_mode: int,
        return_url: str,
        org_id: str,
    ) -> str:
        """Send message to agent and handle response"""
        # Create A2A message
        message = a2a.Message(
            role="user",
            parts=[a2a.TextPart(text=message_text)],
            messageId=uuid4().hex,
            contextId=channel_id,
            taskId=task_id,
            metadata={
                "telex_user_id": standard_msg.user_id,
                "telex_channel_id": standard_msg.channel_id,
                "org_id": standard_msg.org_id,
            },
        )

        if len(standard_msg.media) > 0:
            for media in standard_msg.media:
                file_part = a2a.FilePart(
                    file=a2a.FileContent(
                        uri=str(media.file_link),
                        mimeType=media.mime_type,
                        name=media.file_name,
                    )
                )
                message.parts.append(file_part)

            standard_msg.media = []

        # For now, let's prefer push notifications
        is_streaming_agent = False # agent.capabilities.streaming
        rpc_request = None

        if is_streaming_agent:
            rpc_request = a2a.StreamMessageRequest(
                id=uuid4().hex,
                params=a2a.MessageSendParams(message=message),
            )
        else:
            rpc_request = a2a.SendMessageRequest(
                id=uuid4().hex,
                params=a2a.MessageSendParams(message=message),
            )

        log.info("Agent capabilities", agent_capailities=agent.capabilities)
        # Handle push notifications if supported
        if agent.capabilities and agent.capabilities.pushNotifications:
            return self._handle_push_notification_agent(
                agent,
                rpc_request,
                channel_id,
                standard_msg,
                tasks_key,
                debug_mode,
                return_url,
                org_id,
            )
        if agent.capabilities and agent.capabilities.streaming:
            return self._handle_streaming_agent(
                agent,
                rpc_request,
                channel_id,
                standard_msg,
                tasks_key,
                debug_mode,
                return_url,
                org_id,
            )
        return self._handle_blocking_agent(
            agent,
            rpc_request,
            channel_id,
            standard_msg,
            tasks_key,
            debug_mode,
            return_url,
            org_id,
        )

    def _handle_streaming_agent(
        self,
        agent: Integration,
        rpc_request: a2a.SendMessageRequest,
        channel_id: str,
        standard_msg: TelexStandardFormatModel,
        tasks_key: str,
        debug_mode: int,
        return_url: str,
        org_id: str,
    ) -> str:
        LoggingManager.agent_log_entry(channel_id, "REQUEST", rpc_request.model_dump())

        with self.http_client.post(
            agent.base_url, json=rpc_request.model_dump(), stream=True
        ) as res:
            content_type = res.headers.get("Content-Type", "")
            if "text/event-stream" not in content_type:
                raise ValueError("Expected text/event-stream response")

            standard_msg.message = ""

            for line in res.iter_lines(decode_unicode=True):
                if line and line.strip() == "data: [DONE]":
                    break
                if line and line.startswith("data:"):
                    json_data = line[len("data: ") :]
                    a2a_response = a2a.SendMessageResponse.model_validate_json(
                        json_data
                    )

                    if a2a_response.result.kind == "message":
                        standard_msg = (
                            self.response_manager.extract_media_and_text_parts(
                                message_parts=a2a_response.result.parts,
                                standard_msg=standard_msg
                            )
                        )

            self.message_sender.send_to_dm_channel(standard_msg)
        logger.error("No valid data received from stream")

    def _handle_push_notification_agent(
        self,
        agent,
        rpc_request: a2a.SendMessageRequest,
        channel_id: str,
        standard_msg: TelexStandardFormatModel,
        tasks_key: str,
        debug_mode: int,
        return_url: str,
        org_id: str,
    ) -> str:
        """Handle agent with push notification support"""
        # Configure push notifications
        url = URLManager.get_webhook_url(self.config.app_env, channel_id)

        # Get API key
        api_key_obj = self.db_service.fetch_single_row(
            query=queries.fetch_api_key, model_class=None, params=(channel_id,)
        )
        api_key = api_key_obj.get("agent_api_key") if api_key_obj else None

        # Configure push notification
        configuration = a2a.MessageSendConfiguration(
            acceptedOutputModes=["text/plain", "image/png", "image/jpg"],
            historyLength=1,
            pushNotificationConfig=a2a.PushNotificationConfig(
                url=url,
                authentication=a2a.PushNotificationAuthenticationInfo(
                    credentials=api_key, schemes=["TelexApiKey"]
                ),
            ),
            blocking=False,
        )
        rpc_request.params.configuration = configuration

        LoggingManager.agent_log_entry(channel_id, "REQUEST", rpc_request.model_dump())

        # Send request
        res = self.http_client.post(agent.base_url, json=rpc_request.model_dump())
        a2a_response = a2a.SendMessageResponse.model_validate_json(res.text)

        LoggingManager.agent_log_entry(
            channel_id, "IMMEDIATE RESPONSE", a2a_response.model_dump()
        )

        if hasattr(a2a_response, "result") and a2a_response.result:
            self.response_manager.handle_send_message_success_response(
                a2a_response,
                standard_msg,
                None,
                tasks_key,
                debug_mode,
                agent,
                return_url,
                channel_id,
                org_id,
                True,
            )

        if hasattr(a2a_response, "error") and a2a_response.error:
            self.response_manager.handle_send_message_error_response(
                a2a_response, standard_msg, None, tasks_key
            )

        return "Finished sending message, expecting push notification response"

    def _handle_blocking_agent(
        self,
        agent: Integration,
        rpc_request: a2a.SendMessageRequest,
        channel_id: str,
        standard_msg: TelexStandardFormatModel,
        tasks_key: str,
        debug_mode: int,
        return_url: str,
        org_id: str,
    ) -> str:
        """Handle agent without push notification support (blocking)"""
        # Send request
        LoggingManager.agent_log_entry(channel_id, "REQUEST", rpc_request.model_dump())
        res = self.http_client.post(agent.base_url, json=rpc_request.model_dump())

        # Log response
        try:
            response_data = res.json()
        except ValueError:
            response_data = res.text
        LoggingManager.agent_log_entry(channel_id, "IMMEDIATE RESPONSE", response_data)

        # Parse response
        a2a_response = a2a.SendMessageResponse.model_validate_json(res.text)

        if hasattr(a2a_response, "result") and a2a_response.result:
            self.response_manager.handle_send_message_success_response(
                a2a_response,
                standard_msg,
                None,
                tasks_key,
                debug_mode,
                agent,
                return_url,
                channel_id,
                org_id,
            )

        if hasattr(a2a_response, "error") and a2a_response.error:
            self.response_manager.handle_send_message_error_response(
                a2a_response, standard_msg, None, tasks_key, return_url
            )

        # Send response
        # self.message_sender.send_to_dm_channel(standard_msg)

        return "Finished direct message processing"
