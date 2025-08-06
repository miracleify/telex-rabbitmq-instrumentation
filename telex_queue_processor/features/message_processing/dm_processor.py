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
    Integration,
)
from telex_queue_processor.core.helpers_dir.helper_types import (
    DMContext,
    AgentRequestContext,
    ResponseContext,
    DebugContext,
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
    ChannelManager,
    LoggingManager,
    URLManager
)
from telex_queue_processor.core.helpers_dir.debug_manager import DebugManager
from telex_queue_processor.core.helpers_dir.response_manager import ResponseManager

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
            redis_client=redis_client, logger=logger, db_service=db_service, config=self.config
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
            # Initialize context from incoming data
            context = self._create_dm_context(data)

            # Mark channel as DM channel
            self.redis_client.sadd(
                redis_keys.direct_message_channels, context.channel_id
            )

            # Handle existing tasks
            if self.redis_client.exists(context.tasks_key):
                early_return = self._handle_existing_tasks(context)
                if early_return:
                    return early_return

            # Set up debug mode
            self._setup_debug_mode(context)

            # Fetch and validate agent
            self._fetch_agent(context)

            # Process message and handle debug commands
            debug_return = self._process_message_and_debug(context)
            if debug_return:
                return debug_return

            # Send message to agent
            return self._send_message_to_agent(context)

        except Exception as e:
            self.logger.error(f"Error processing direct message: {e}")
            raise MessageProcessingError(f"Failed to process direct message: {str(e)}")

    def _create_dm_context(self, data: Dict[str, Any]) -> DMContext:
        """Create DM context from incoming data"""
        channel_id = data.get("channel_id")
        agent_id = data.get("agent_id")
        org_id = data.get("org_id")
        return_url = data.get("return_url")

        if not channel_id or not agent_id:
            raise MessageProcessingError(
                "Missing required fields: channel_id or agent_id"
            )

        # Create standard message format
        standard_msg = TelexStandardFormatModel(**data.get("message_content", {}))
        standard_msg.org_id = org_id
        standard_msg.is_dm = True

        return DMContext(
            channel_id=channel_id,
            agent_id=agent_id,
            org_id=org_id,
            return_url=return_url,
            standard_msg=standard_msg,
            tasks_key=redis_keys.channel_tasks_prefix + channel_id,
            dm_meta_key=redis_keys.channel_meta_prefix + channel_id,
        )

    def _handle_existing_tasks(self, context: DMContext) -> Optional[str]:
        """Handle existing tasks in the queue"""
        result = self.task_manager.process_existing_tasks(
            context.tasks_key, context.return_url, context.standard_msg
        )

        (
            context.task_id,
            context.latest_task,
            should_return_early,
            early_return_message,
        ) = result

        return early_return_message if should_return_early else None

    def _setup_debug_mode(self, context: DMContext):
        """Setup debug mode from Redis"""
        if self.redis_client.exists(context.dm_meta_key):
            context.debug_mode = int(
                self.redis_client.hget(context.dm_meta_key, redis_keys.debug_mode)
            )
        print("debug mode", context.debug_mode)

    def _fetch_agent(self, context: DMContext):
        """Fetch agent details from database"""
        query = (
            queries.fetch_agent_details_by_agent_and_org_id
            if context.org_id
            else queries.fetch_agent_details
        )
        params = (
            (context.agent_id, context.org_id)
            if context.org_id
            else (context.agent_id,)
        )

        log.info("params for single agent fetch are", params=params)

        context.agent = self.db_service.fetch_single_row(
            query=query,
            model_class=Integration,
            params=params,
        )

        if not context.agent:
            raise AgentNotFoundError(f"No agent found for agent_id: {context.agent_id}")

    def _process_message_and_debug(self, context: DMContext) -> Optional[str]:
        """Process message text and handle debug commands"""
        soup = BeautifulSoup(context.standard_msg.message, "html.parser")
        context.message_text = soup.get_text()
        context.standard_msg.message = ""

        debug_context = DebugContext.from_dm(context)

        message_text, debug_mode, should_return_early = (
            self.debug_manager.handle_debug_command(debug_context)
        )

        context.message_text = message_text
        context.debug_mode = debug_mode

        return (
            f"Turned {'on' if debug_mode else 'off'} debug mode"
            if should_return_early
            else None
        )

    def _send_message_to_agent(self, context: DMContext) -> str:
        """Send message to agent and handle response"""
        # Create agent request context
        agent_context = self._create_agent_request_context(context)

        # Route to appropriate handler based on agent capabilities
        if context.agent.capabilities and context.agent.capabilities.pushNotifications:
            return self._handle_push_notification_agent(context, agent_context)
        elif context.agent.capabilities and context.agent.capabilities.streaming:
            return self._handle_streaming_agent(context, agent_context)
        else:
            # Handle blocking agent directly
            LoggingManager.agent_log_entry(
                context.channel_id, "REQUEST", agent_context.rpc_request.model_dump()
            )

            response = self.http_client.post(
                agent_context.agent.base_url,
                json=agent_context.rpc_request.model_dump(),
            )
            self._handle_agent_response(context, agent_context, response, is_push=False)
            return "Finished direct message processing"

    def _create_agent_request_context(self, context: DMContext) -> AgentRequestContext:
        """Create agent request context with A2A message"""
        # Create A2A message
        message = a2a.Message(
            role="user",
            parts=[a2a.TextPart(text=context.message_text)],
            messageId=uuid4().hex,
            contextId=context.context_id,
            taskId=context.task_id,
            metadata={
                "telex_user_id": context.standard_msg.user_id,
                "telex_channel_id": context.standard_msg.channel_id,
                "org_id": context.standard_msg.org_id,
            },
        )

        # Add media parts if present
        if len(context.standard_msg.media) > 0:
            for media in context.standard_msg.media:
                file_part = a2a.FilePart(
                    file=a2a.FileContent(
                        uri=str(media.file_link),
                        mimeType=media.mime_type,
                        name=media.file_name,
                    )
                )
                message.parts.append(file_part)
            context.standard_msg.media = []

        # Determine request type
        is_streaming = False  # agent.capabilities.streaming - disabled for now

        if is_streaming:
            rpc_request = a2a.StreamMessageRequest(
                id=uuid4().hex,
                params=a2a.MessageSendParams(message=message),
            )
        else:
            rpc_request = a2a.SendMessageRequest(
                id=uuid4().hex,
                params=a2a.MessageSendParams(message=message),
            )

        log.info("Agent capabilities", agent_capailities=context.agent.capabilities)

        return AgentRequestContext(
            agent=context.agent, rpc_request=rpc_request, is_streaming=is_streaming
        )

    def _handle_streaming_agent(
        self, context: DMContext, agent_context: AgentRequestContext
    ) -> str:
        """Handle streaming agent response"""
        LoggingManager.agent_log_entry(
            context.channel_id, "REQUEST", agent_context.rpc_request.model_dump()
        )

        with self.http_client.post(
            agent_context.agent.base_url,
            json=agent_context.rpc_request.model_dump(),
            stream=True,
        ) as res:
            # Validate response
            content_type = res.headers.get("Content-Type", "")
            if "text/event-stream" not in content_type:
                raise ValueError("Expected text/event-stream response")

            # Process streaming data
            context.standard_msg.message = ""
            for line in res.iter_lines(decode_unicode=True):
                if line and line.strip() == "data: [DONE]":
                    break
                if line and line.startswith("data:"):
                    json_data = line[len("data: ") :]
                    a2a_response = a2a.SendMessageResponse.model_validate_json(
                        json_data
                    )

                    if a2a_response.result.kind == "message":
                        context.standard_msg = (
                            self.response_manager.extract_media_and_text_parts(
                                message_parts=a2a_response.result.parts,
                                standard_msg=context.standard_msg,
                            )
                        )

            self.message_sender.send_to_dm_channel(context.standard_msg)

        logger.error("No valid data received from stream")
        return "Streaming completed"

    def _handle_push_notification_agent(
        self, context: DMContext, agent_context: AgentRequestContext
    ) -> str:
        """Handle agent with push notification support"""
        # Get push notification URL and API key
        push_notification_url = URLManager.get_webhook_url(
            self.config.app_env, context.channel_id
        )

        api_key_obj = self.db_service.fetch_single_row(
            query=queries.fetch_api_key, model_class=None, params=(context.channel_id,)
        )
        api_key = api_key_obj.get("agent_api_key") if api_key_obj else None

        # Configure push notification
        configuration = a2a.MessageSendConfiguration(
            acceptedOutputModes=["text/plain", "image/png", "image/jpg"],
            historyLength=1,
            pushNotificationConfig=a2a.PushNotificationConfig(
                url=push_notification_url,
                authentication=a2a.PushNotificationAuthenticationInfo(
                    credentials=api_key, schemes=["TelexApiKey"]
                ),
            ),
            blocking=False,
        )
        agent_context.rpc_request.params.configuration = configuration

        # Send request and handle response
        LoggingManager.agent_log_entry(
            context.channel_id,
            "REQUEST",
            agent_context.rpc_request.model_dump(),
            context.agent,
        )

        response = self.http_client.post(
            agent_context.agent.base_url, json=agent_context.rpc_request.model_dump()
        )
        self._handle_agent_response(context, agent_context, response, is_push=True)

        return "Finished sending message, expecting push notification response"

    def _handle_agent_response(
        self,
        context: DMContext,
        agent_context: AgentRequestContext,
        response,
        is_push: bool,
    ):
        """Handle agent response"""
        # Log response
        try:
            response_data = response.json()
        except ValueError:
            response_data = response.text

        LoggingManager.agent_log_entry(
            context.channel_id, "IMMEDIATE RESPONSE", response_data, agent_context.agent
        )

        # Parse response
        a2a_response = a2a.SendMessageResponse.model_validate_json(response.text)

        if hasattr(a2a_response, "result") and a2a_response.result:
            response_context = ResponseContext.from_dm(
                dm=context, a2a_response=a2a_response
            )

            self.response_manager.handle_send_message_success_response(response_context)

        if hasattr(a2a_response, "error") and a2a_response.error:
            self.response_manager.handle_send_message_error_response(
                a2a_response,
                context.standard_msg,
                context.latest_task,
                context.tasks_key,
                context.return_url,
            )
