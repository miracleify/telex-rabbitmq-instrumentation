"""
Webhook Message Processor
Handles processing of webhook messages from integrations
"""

from typing import Dict, Any
from redis import Redis

from telex_queue_processor.models import a2a
from telex_queue_processor.services.redis import redis_keys
from telex_queue_processor.models.integrations import Integration
from telex_queue_processor.config.logger import logger
from telex_queue_processor.shared.exceptions import MessageProcessingError
from telex_queue_processor.models.integrations import TelexStandardFormatModel
from telex_queue_processor.core.helpers import (
    ResponseManager,
    TaskManager,
    MessageSender,
    IntegrationManager,
    ChannelManager,
    LoggingManager
)
from telex_queue_processor.core.database import DatabaseService

class WebhookProcessor:
    """Processes webhook messages from external integrations"""

    def __init__(self, redis_client: Redis, http_client, db_service: DatabaseService, integration_manager: IntegrationManager, config, logger):
        self.redis_client = redis_client
        self.http_client = http_client
        self.config = config
        self.logger = logger
        self.integration_manager = integration_manager
        self.response_manager = ResponseManager(redis_client=redis_client, db_service=db_service)
        self.message_sender = MessageSender(http_client)
        self.channel_manager = ChannelManager(db_service=db_service, redis_client=redis_client)
        self.task_manager = TaskManager(
            redis_client=redis_client, channel_manager=self.channel_manager, message_sender=self.message_sender
        )

    def process_webhook_message(self, data: Dict[str, Any], channel_id: str) -> str:
        """
        Process a webhook message from an external integration

        Args:
            data: Webhook data containing message content and metadata

        Returns:
            Success message
        """
        try:
            # Create standard message format
            message_content = data.get("message_content", {})
            standard_msg = TelexStandardFormatModel(**message_content)
            standard_msg.channel_id = channel_id

            # Webhook messages are typically from bots/integrations
            if not standard_msg.user_id:
                standard_msg.username = standard_msg.username or "Webhook Bot"

            self.logger.info(f"Processed webhook message for channel: {channel_id}")

            return "Webhook message processed successfully"

        except Exception as e:
            self.logger.error(f"Error processing webhook message: {e}")
            raise MessageProcessingError(f"Failed to process webhook message: {str(e)}")

    def process_return_message(
        self, data: Dict[str, Any], channel_id: str, agent_details: Integration
    ) -> str:
        return_url = data.get("return_url")
        org_id = agent_details.org_id
        standard_msg = TelexStandardFormatModel(
            message="",
            channel_id=channel_id,
            org_id=org_id,
            is_dm=True,
            media=[],
        )

        a2a_response = a2a.SendMessageResponse(**data.get("message_content", {}))

        LoggingManager.agent_log_entry(channel_id, "WEBHOOK RESPONSE", a2a_response.model_dump())

        tasks_key = redis_keys.channel_tasks_prefix + channel_id
        dm_meta_key = redis_keys.channel_meta_prefix + channel_id
        task_id = None
        debug_mode = 0

        latest_task = None
        if self.redis_client.exists(tasks_key):
            task_id, latest_task, _, _ = self.task_manager.process_existing_tasks(
                tasks_key, return_url, standard_msg
            )

        agent = self.integration_manager.complete_integration_fetch(
            integration=agent_details
        )

        if self.redis_client.exists(dm_meta_key):
            debug_mode = int(self.redis_client.hget(dm_meta_key, redis_keys.debug_mode))

        if hasattr(a2a_response, "result") and a2a_response.result:
            self.response_manager.handle_send_message_success_response(
                a2a_response,
                standard_msg,
                latest_task,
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
                a2a_response, standard_msg, latest_task, tasks_key
            )

        self.message_sender.send_to_dm_channel(return_url, standard_msg)
        return "Sent return message to DM conversation"
