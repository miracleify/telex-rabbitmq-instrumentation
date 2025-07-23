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
from telex_queue_processor.features.agent_communication.misc import dummy_workflow2 as dummy_workflow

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

            test_channel_ids = ["01974c0b-33e9-7540-8748-f7a955946ec3"]

            if not channel_id:
                raise ChannelNotFoundError("No channel id or webhook slug supplied")
            
            if channel_id not in test_channel_ids:
                raise ChannelNotFoundError("Supplied channel id is not part of test ids")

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

            self.orchestrator_service.run_workflow(dummy_workflow, standard_msg)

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
