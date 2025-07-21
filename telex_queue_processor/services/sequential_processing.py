from typing import List, Tuple
from telex_queue_processor.services.http_client import HttpClient
from telex_queue_processor.config.logger import logger
from telex_queue_processor.core.database import DatabaseService
from telex_queue_processor.core.helpers import IntegrationManager
from telex_queue_processor.config.app_config import AppConfig
from telex_queue_processor.models.integrations import (
    TelexStandardFormatModel,
    Integration,
)
from requests import RequestException

class SequentialProcessing:
    def __init__(
        self,
        http_client: HttpClient,
        db_service: DatabaseService,
        config: AppConfig,
        integration_manager: IntegrationManager,
    ):
        self.http_client = http_client
        self.config = config
        self.db_service = db_service
        self.integration_manager = integration_manager

    def group_integrations_by_type(
        self,
        integrations: List[Integration],
    ) -> Tuple[List[Integration], List[Integration], List[Integration]]:
        modifier_integrations = []
        interval_integrations = []
        output_integrations = []

        for integration in integrations:
            integration = self.integration_manager.complete_integration_fetch(
                integration
            )

            if integration.type == "modifier":
                modifier_integrations.append(integration)
            elif integration.type == "output":
                output_integrations.append(integration)
            elif integration.type == "interval" and integration.target_url:
                interval_integrations.append(integration)

        return modifier_integrations, interval_integrations, output_integrations

    def modify_message_in_chain(
        self,
        standard_msg: TelexStandardFormatModel,
        modifier_integrations: list[Integration],
    ) -> TelexStandardFormatModel:
        for integration in modifier_integrations:
            target_url = integration.target_url

            if not target_url:
                continue

            request_object = {
                "message": standard_msg.message,
                "channel_id": integration.channel_id,
                "thread_id": standard_msg.thread_id,
                "org_id": standard_msg.org_id,
                "settings": integration.settings,
                "media": standard_msg.media,
                "user_type": "user" if standard_msg.user_id else "bot",
            }

            try:
                response = self.http_client.post(target_url, json=request_object)

                if response.status_code != 200:
                    logger.error(
                        f"Failed to send message to {target_url} (Status: {response.status_code}): {response.text}"
                    )
                    continue

                try:
                    response_json = response.json()
                    standard_msg.message = response_json.get(
                        "message", standard_msg.message
                    )
                except ValueError:
                    logger.error(
                        f"Failed to parse JSON response from {target_url}: {response.text}"
                    )
                    continue  # Move to next integration

            except RequestException as e:
                logger.error(f"Request failed for {target_url}: {e}")
                continue  # Move to next integration

        return standard_msg
