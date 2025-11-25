"""
Message sending utilities for different channel types
"""

from telex_queue_processor.models.integrations import (
    Integration,
    TelexStandardFormatModel,
    MessageType,
)
from telex_queue_processor.services.http_client import HttpClient
from telex_queue_processor.config.app_config import AppConfig
from .helper_types import TargetURLType
from .url_manager import URLManager


class MessageSender:
    """Handles sending messages to different channels"""

    def __init__(self, config: AppConfig, http_client=HttpClient, logger=None):
        self.http_client = http_client
        self.config = config
        self.logger = logger or globals()["logger"]

    def send_to_dm_channel(self, standard_msg: TelexStandardFormatModel, rethrow_error=False):
        """
        Send message to DM channel

        Args:
            standard_msg: Standard message format
        """
        try:
            target_url = URLManager.get_return_url(
                environment=self.config.app_env, url_type=TargetURLType.DM
            )

            self.logger.info(
                f"Sending to dm channel with target url {target_url}"
            )
            res = self.http_client.post(target_url, data=standard_msg.model_dump_json())
            if not res.ok:
                raise Exception(f"{res.status_code}, {res.text}")
        except Exception as e:
            self.logger.error(f"Failed to send to DM channel: {e}")

            if rethrow_error:
                raise e

    def send_to_telex_channel(
        self,
        standard_msg: TelexStandardFormatModel,
        agent_details: Integration = None,
    ):
        """
        Send message to Telex channel

        Args:
            standard_msg: Standard message format
            agent_details: Integration details for agent
        """
        try:
            target_url = URLManager.get_return_url(
                environment=self.config.app_env, url_type=TargetURLType.CHANNEL
            )

            send_as_webhook = standard_msg.event_name and standard_msg.status

            if not send_as_webhook:
                if standard_msg.user_id and standard_msg.type == MessageType.THREAD:
                    pass
                else:
                    standard_msg.type = MessageType.REGULAR
                    if agent_details and agent_details.bot_profile:
                        standard_msg.agent_name = agent_details.bot_profile.name
                    else:
                        # TODO: When restricting by webhooks, remove this
                        standard_msg.agent_name = "Bro Tenacious"

                    if standard_msg.reply and standard_msg.thread_id:
                        standard_msg.type = MessageType.THREAD

            res = self.http_client.post(target_url, data=standard_msg.model_dump_json())
            if not res.ok:
                raise Exception(f"status code: {res.status_code}, body {res.text}")

        except Exception as e:
            self.logger.error(f"Failed to send to telex channel: {e}")
        finally:
            return None
        
    def send_to_telex_channel_as_webhook(
        self,
        standard_msg: TelexStandardFormatModel
    ):
        """
        Send message to Telex channel

        Args:
            standard_msg: Standard message format
            agent_details: Integration details for agent
        """
        try:
            target_url = URLManager.get_classic_webhook_url(
                environment=self.config.app_env, channel_id=standard_msg.channel_id
            )

            res = self.http_client.post(target_url, data=standard_msg.model_dump_json())

            print(res.text)
            if not res.ok:
                raise Exception(f"status code: {res.status_code}, body {res.text}")

        except Exception as e:
            self.logger.error(f"Failed to send to telex channel: {e}")
        finally:
            return None

    def send_to_telex_channel_v2(
        self,
        standard_msg: TelexStandardFormatModel,
    ) -> None:
        try:
            target_url = URLManager.get_return_url(
                environment=self.config.app_env, url_type=TargetURLType.CHANNEL
            )

            standard_msg.type = MessageType.THREAD

            response = self.http_client.post(
                url=target_url, data=standard_msg.model_dump_json()
            )

            if not response.ok:
                raise Exception(
                    f"Status code: {response.status_code}, body: {response.text}"
                )

            return response.text

        except Exception as e:
            self.logger.error(f"Failed to send to Telex channel: {e}")