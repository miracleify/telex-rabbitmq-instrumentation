"""
Channel Message Processor
Handles processing of messages in channels (both webhook and user messages)
"""

from typing import Dict, Any
from redis import Redis

from telex_queue_processor.shared.exceptions import (
    MessageProcessingError,
    ChannelNotFoundError,
)
from telex_queue_processor.models.integrations import (
    TelexStandardFormatModel,
    Integration,
)
from telex_queue_processor.core.database import DatabaseService
from telex_queue_processor.services.redis import redis_keys
from telex_queue_processor.core.helpers import ChannelManager
from telex_queue_processor.services.sequential_processing import SequentialProcessing
from telex_queue_processor.services.parallel_processing import ParallelProcessing
import telex_queue_processor.queries.integrations as queries
from telex_queue_processor.config.app_config import AppConfig
from telex_queue_processor.services.http_client import HttpClient
from telex_queue_processor.features.agent_communication.orchestrator_service import (
    OrchestratorService,
)

app_config = AppConfig()


class ChannelProcessor:
    """Processes channel messages (both webhook and user messages)"""

    def __init__(
        self,
        *,
        redis_client: Redis,
        db_service: DatabaseService,
        http_client: HttpClient,
        sequential_processing_service: SequentialProcessing = None,
        parallel_processing_service: ParallelProcessing = None,
        orchestrator_service: OrchestratorService,
        config,
        logger,
    ):
        self.redis_client = redis_client
        self.http_client = http_client
        self.db_service = db_service
        self.config = config
        self.logger = logger
        self.sequential_processing_service = sequential_processing_service
        self.parallel_processing_service = parallel_processing_service
        self.orchestrator_service = orchestrator_service
        self.channel_manager = ChannelManager(
            redis_client=redis_client, db_service=db_service
        )
        self.dummy_workflow = self._dummy_workflow2

    _dummy_workflow = {
        "id": "pdf-to-content-suite",
        "name": "PDF to Content Suite",
        "tags": ["something", "something"],
        "meta": {},
        "short_description": "something something",
        "long_description": "more stuff",
        "agents": [
            {
                "id": "pdf-to-markdown",
                "type": "agent",
                "url": "https://markdown-agent.com",
                "name": "PDF to Markdown",
                "responseMode": "streaming",
                "maxRetries": 3,
                "timeout": 600000,
            },
            {
                "id": "pptx-creator",
                "type": "agent",
                "url": "https://pptx-agent.com",
                "name": "PPTX Creator",
                "responseMode": "webhook",
                "maxRetries": 2,
                "timeout": 300000,
            },
            {
                "id": "mailer",
                "type": "agent",
                "url": "https://mailer-agent.com",
                "name": "Email Sender",
                "responseMode": "polling",
                "maxRetries": 3,
                "timeout": 60000,
            },
            {
                "id": "podcast-creator",
                "type": "agent",
                "url": "https://podcast-agent.com",
                "name": "Podcast Creator",
                "responseMode": "webhook",
                "maxRetries": 3,
                "timeout": 300000,
            },
            {
                "id": "spotify-uploader",
                "type": "agent",
                "url": "https://spotify-agent.com",
                "name": "Spotify Uploader",
                "responseMode": "webhook",
                "maxRetries": 2,
                "timeout": 120000,
            },
        ],
        "connections": [
            {"from": "pdf-to-markdown", "to": "pptx-creator", "condition": "success"},
            {
                "from": "pdf-to-markdown",
                "to": "podcast-creator",
                "condition": "success",
            },
            {"from": "pptx-creator", "to": "mailer", "condition": "success"},
            {
                "from": "podcast-creator",
                "to": "spotify-uploader",
                "condition": "success",
            },
        ],
        "settings": {
            "maxExecutionTime": 3600000,
            "retryPolicy": "exponential",
            "errorHandling": "stop",
        },
    }

    _dummy_workflow2 = {
        "id": "pdf-to-audio",
        "name": "PDF to Audio",
        "tags": ["something", "something"],
        "meta": {},
        "short_description": "Text to speech workflow from a pdf",
        "long_description": "more stuff",
        "agents": [
            {
                "id": "5aa0497e-b277-5289-91be-c894e65a0589",
                "type": "agent",
                # "url": "https://system-integration.telex.im/pdf-workflow-agents/pdf-to-markdown",
                "url": "https://tailservice.osinachi.me/pdf-to-markdown/",
                "name": "PDF to Markdown",
                "responseMode": "webhook",
                "maxRetries": 3,
                "timeout": 600000,
            },
            {
                "id": "b6f34919-d876-5ac8-9b82-0a4723d91658",
                "type": "agent",
                # "url": "http://system-integration.telex.im/pdf-workflow-agents/text-to-speech",
                "url": "https://tailservice.osinachi.me/text-to-speech/",
                "name": "PPTX Creator",
                "responseMode": "webhook",
                "maxRetries": 2,
                "timeout": 300000,
            },
        ],
        "connections": [
            {"from": "pdf-to-markdown", "to": "text-to-speech", "condition": "success"},
        ],
        "settings": {
            "maxExecutionTime": 3600000,
            "retryPolicy": "exponential",
            "errorHandling": "stop",
        },
    }

    def process_channel_message(self, data: Dict[str, Any]) -> str:
        """
        Process a channel message (webhook or user message)

        Args:
            data: Message data containing channel_id, message_content, return_url, etc.

        Returns:
            Success message
        """
        try:
            # Validate input data
            if not isinstance(data, dict):
                raise MessageProcessingError(
                    f"Invalid data type received: {type(data)}"
                )

            # Extract channel ID
            channel_id = self.channel_manager.extract_channel_id(
                data.get("channel_id"), data.get("webhook_slug")
            )

            if not channel_id:
                raise ChannelNotFoundError("No channel id or webhook slug supplied")

            # Create standard message format
            message_content = data.get("message_content", {})
            standard_msg = TelexStandardFormatModel.model_validate(message_content)
            standard_msg.channel_id = channel_id

            return_url = data.get("return_url")

            # Process message based on whether it's from a user or webhook
            if not standard_msg.user_id:
                # Webhook message - need to get org_id
                org_id = self._get_org_id_for_webhook(channel_id)
                standard_msg.org_id = org_id

            self.orchestrator_service.run_workflow(self.dummy_workflow, standard_msg)

            # print(standard_msg.org_id, channel_id)

            # Get integrations for this channel
            # agents = self._fetch_channel_integrations(standard_msg.org_id, channel_id)

            # workflow = self._fetch_channel_workflow(channel_id, standard_msg.org_id)

            return "Finished processing channel message"

        except Exception as e:
            self.logger.error(f"Error processing channel message: {e}")
            raise MessageProcessingError(f"Failed to process channel message: {str(e)}")

    def _get_org_id_for_webhook(self, channel_id: str) -> str:
        """Get organization ID for webhook messages"""
        # Check Redis cache first
        org_id = self.redis_client.hget(
            redis_keys.channel_id_org_id_mapping, channel_id
        )

        if not org_id:
            # Query database
            org_channel = self.db_service.fetch_single_row(
                query=queries.fetch_organisation_id_by_channel_id,
                model_class=None,
                params=(channel_id,),
            )

            if org_channel:
                org_id = org_channel.get("organisation_id", "")
                # Cache the result
                self.redis_client.hset(
                    redis_keys.channel_id_org_id_mapping, channel_id, org_id
                )
            else:
                raise ChannelNotFoundError(
                    f"No organization found for channel: {channel_id}"
                )

        return org_id

    def _fetch_channel_integrations(
        self, org_id: str, channel_id: str
    ) -> list[Integration]:
        """Fetch integrations for the given organization and channel"""
        integrations = self.db_service.fetch_rows(
            query=queries.fetch_integrations_by_channel_and_org_id,
            model_class=Integration,
            params=(channel_id, org_id),
        )

        return integrations
