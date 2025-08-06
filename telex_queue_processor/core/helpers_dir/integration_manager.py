"""
Integration management for fetching and completing integration data
"""

import json
from cachetools import TTLCache
from telex_queue_processor.models.integrations import (
    Integration,
    AuthSettings,
    BotProfile,
)
from telex_queue_processor.queries.integrations import (
    fetch_agent_details_by_preshared_key,
)
import telex_queue_processor.models.a2a as a2a
from telex_queue_processor.services.http_client import HttpClient
from telex_queue_processor.config.logger import logger
from telex_queue_processor.core.database import DatabaseService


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