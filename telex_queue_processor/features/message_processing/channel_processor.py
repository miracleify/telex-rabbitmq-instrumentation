"""
Channel Message Processor
Handles processing of messages in channels (both webhook and user messages)
"""

from typing import Dict, Any
from bs4 import BeautifulSoup

from telex_queue_processor.config.logger import logger
from telex_queue_processor.shared.exceptions import MessageProcessingError, ChannelNotFoundError
from telex_queue_processor.models.integrations import TelexStandardFormatModel, Integration
from telex_queue_processor.core.database import DatabaseService
from telex_queue_processor.services.redis import redis_keys
from telex_queue_processor.core.helpers import ChannelManager
from telex_queue_processor.services.sequential_processing import (
    modify_message_in_chain,
    group_integrations_by_type
)
from telex_queue_processor.services.parallel_processing import send_to_integrations
import telex_queue_processor.queries.integrations as queries
from telex_queue_processor.config.app_config import AppConfig

app_config = AppConfig()

class ChannelProcessor:
    """Processes channel messages (both webhook and user messages)"""
    
    def __init__(self, redis_client, db_service: DatabaseService, http_client, config, logger):
        self.redis_client = redis_client
        self.http_client = http_client
        self.db_service = db_service
        self.config = config
        self.logger = logger
        self.channel_manager = ChannelManager(redis_client=redis_client, db_service=db_service)
    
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
                raise MessageProcessingError(f"Invalid data type received: {type(data)}")
            
            # Extract channel ID
            channel_id = self.channel_manager.extract_channel_id(
                data.get("channel_id"), data.get("webhook_slug")
            )
            
            if not channel_id:
                raise ChannelNotFoundError("No channel id or webhook slug supplied")
            
            # Create standard message format
            message_content = data.get("message_content", {})
            standard_msg = TelexStandardFormatModel(**message_content)
            standard_msg.channel_id = channel_id
            
            return_url = data.get("return_url")
            
            # Process message based on whether it's from a user or webhook
            if not standard_msg.user_id:
                # Webhook message - need to get org_id
                org_id = self._get_org_id_for_webhook(channel_id)
                standard_msg.org_id = org_id
            
            # Get integrations for this channel
            integrations = self._fetch_channel_integrations(standard_msg.org_id, channel_id)
            
            # Group integrations by type
            modifier_integrations, interval_integrations, output_integrations = (
                group_integrations_by_type(integrations)
            )
            
            # Process message through modifier chain
            standard_msg = modify_message_in_chain(standard_msg, modifier_integrations)
            
            # Send modified message back to channel
            self.channel_manager.send_to_telex_channel(return_url, standard_msg)
            
            # Send to output and interval integrations
            send_to_integrations(
                standard_msg, interval_integrations + output_integrations
            )
            
            return "Finished processing channel message"
            
        except Exception as e:
            self.logger.error(f"Error processing channel message: {e}")
            raise MessageProcessingError(f"Failed to process channel message: {str(e)}")
    
    def _get_org_id_for_webhook(self, channel_id: str) -> str:
        """Get organization ID for webhook messages"""
        # Check Redis cache first
        org_id = self.redis_client.hget(redis_keys.channel_id_org_id_mapping, channel_id)
        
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
                self.redis_client.hset(redis_keys.channel_id_org_id_mapping, channel_id, org_id)
            else:
                raise ChannelNotFoundError(f"No organization found for channel: {channel_id}")
        
        return org_id
    
    def _fetch_channel_integrations(self, org_id: str, channel_id: str):
        """Fetch integrations for the given organization and channel"""
        integrations = self.db_service.fetch_rows(
            query=queries.fetch_integration_by_org_and_channel_id,
            model_class=Integration,
            params=(org_id, channel_id),
        )
        
        return integrations