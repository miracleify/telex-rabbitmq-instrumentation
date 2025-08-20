"""
Message Processing Service
Coordinates different types of message processing (DM, Channel, Webhook)
"""

import asyncio
from typing import Dict, Any
from redis import Redis

from telex_queue_processor.config.structlogging import log
from telex_queue_processor.config.logger import logger
from telex_queue_processor.shared.exceptions import MessageProcessingError
from telex_queue_processor.features.message_processing.dm_processor import DMProcessor
from telex_queue_processor.features.message_processing.channel_processor import (
    ChannelProcessor,
)
from telex_queue_processor.core.helpers import ResponseManager
from telex_queue_processor.features.message_processing.webhook_processor import (
    WebhookProcessor,
)
from telex_queue_processor.services.redis import redis_keys
from telex_queue_processor.services.centrifuge_service import CentrifugeService
from telex_queue_processor.core.database import DatabaseService
from telex_queue_processor.core.helpers import IntegrationManager, ChannelManager
from telex_queue_processor.features.agent_communication.orchestrator_service import (
    OrchestratorService,
)
from telex_queue_processor.services.llm_service import LLMService


class MessageService:
    """Main service for processing different types of messages"""

    def __init__(
        self,
        *,
        redis_client: Redis,
        integration_manager: IntegrationManager,
        db_service: DatabaseService,
        orchestrator_service: OrchestratorService,
        centrifuge_service: CentrifugeService,
        response_manager: ResponseManager,
        llm_service: LLMService,
        http_client,
        channel_manager: ChannelManager,
        config,
        logger,
    ):
        self.redis_client = redis_client
        self.http_client = http_client
        self.config = config
        self.logger = logger
        self.centrifuge_service = centrifuge_service

        self.integration_manager = integration_manager
        self.dm_processor = DMProcessor(
            redis_client=redis_client,
            db_service=db_service,
            http_client=http_client,
            channel_manager=channel_manager,
            centrifuge_service=self.centrifuge_service,
            llm_service=llm_service,
            orchestrator_service=orchestrator_service,
            integration_manager=integration_manager,
            config=config,
            logger=logger,
        )
        self.channel_processor = ChannelProcessor(
            redis_client=redis_client,
            http_client=http_client,
            db_service=db_service,
            centrifuge_service=self.centrifuge_service,
            orchestrator_service=orchestrator_service,
            config=config,
            logger=logger,
        )
        self.channel_manager = channel_manager
        self.webhook_processor = WebhookProcessor(
            redis_client, http_client, db_service, integration_manager, config, logger
        )

    def process_new_message(self, data: Dict[str, Any]) -> str:
        """
        Process a new message (channel or webhook)

        Args:
            data: Message data

        Returns:
            Success message
        """
        try:
            return self.channel_processor.process_channel_message(data)

        except Exception as e:
            self.logger.error(f"Error in process_new_message: {e}")
            raise MessageProcessingError(f"Failed to process new message: {str(e)}")

    def process_direct_message(self, data: Dict[str, Any]) -> str:
        """
        Process a direct message to an agent

        Args:
            data: DM data

        Returns:
            Success message
        """
        try:
            return self.dm_processor.process_direct_message(data)
        
            # loop = asyncio.new_event_loop()
            # asyncio.set_event_loop(loop)
            # try:
            #     return loop.run_until_complete(self.dm_processor.process_direct_message(data))
            # except Exception as e:
            #     log.error("An error occured", error=e)
            # finally:
            #     loop.close()

        except Exception as e:
            self.logger.error(f"Error in process_direct_message: {e}")
            raise MessageProcessingError(f"Failed to process direct message: {str(e)}")

    def process_intervals_message(self, data: Dict[str, Any]) -> str:
        """
        Process a message from processed intervals (push notifications from agents)

        Args:
            data: Processed message data from agent

        Returns:
            Success message
        """
        try:
            channel_id = self.channel_manager.extract_channel_id(
                data.get("channel_id"), data.get("webhook_slug")
            )
            api_key = data.get("api_key")
            agent_details = self.integration_manager.get_agent_details_from_api_key(
                api_key
            )

            route_type = data.get("route_type")

            if not channel_id:
                raise MessageProcessingError("No channel id or webhook slug supplied")

            if route_type == "workflows":
                return self.webhook_processor.handle_workflows_response(
                    execution_id=channel_id, a2a_response=data.get("message_content")
                )

            is_dm_channel = self.redis_client.sismember(
                redis_keys.direct_message_channels, channel_id
            )

            if is_dm_channel:
                return self.webhook_processor.process_dm_return_message(
                    data, channel_id, agent_details
                )

            return self.webhook_processor.process_channel_return_message(
                data, channel_id, agent_details
            )

        except Exception as e:
            self.logger.error(f"Error in process_intervals_message: {e}")
            raise MessageProcessingError(
                f"Failed to process intervals message: {str(e)}"
            )
