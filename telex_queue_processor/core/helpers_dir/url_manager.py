"""
URL management and construction utilities
"""

from telex_queue_processor.core.types.general_types import env_type
from .helper_types import TargetURLType


class URLManager:
    """Manages URL operations and transformations."""

    @staticmethod
    def _get_base_url(environment: env_type) -> str:
        if environment == "staging":
            return "https://api.staging.telex.im"
        elif environment == "production":
            return "https://api.telex.im"
        else:
            raise ValueError(f"Invalid environment: {environment}")

    @staticmethod
    def get_return_url(environment: env_type, url_type: TargetURLType) -> str:
        """
        Get target URL based on environment and type.

        Args:
            environment: The URL's environment.
            url_type: Type of target URL needed.

        Returns:
            Formatted target URL.
        """
        base_url = URLManager._get_base_url(environment)

        if url_type == TargetURLType.CHANNEL or url_type == TargetURLType.WEBHOOK:
            return f"{base_url}/api/v1/channels/backend-queue"
        elif url_type == TargetURLType.DM:
            return f"{base_url}/api/v1/dms/bot-dm-response"

        raise ValueError(f"Unsupported URL type: {url_type}")

    def get_classic_webhook_url(environment: env_type, channel_id: str) -> str:
        base_url = URLManager._get_base_url(environment)
        return f"{base_url}/v1/webhooks/{channel_id}/return"
        

    def get_webhook_url(environment: env_type, channel_id: str) -> str:
        """
        Constructs the webhook URL for receiving agent responses and otherwise.

        Args:
            environment (env_type): The current application environment (e.g., "staging", "production").
            channel_id (str): A the regular or dm channel id

        Returns:
            str: A fully qualified URL pointing to the appropriate webhook endpoint based on the environment.
        """
        prefix = "ping.staging" if environment == "staging" else "ping"
        return f"https://{prefix}.telex.im/v1/a2a/return/{channel_id}"

    def get_workflow_webhook_url(environment: env_type, execution_id: str) -> str:
        """
        Constructs the webhook URL for receiving agent responses and otherwise.

        Args:
            environment (env_type): The current application environment (e.g., "staging", "production").
            execution_id (str): execution identifier of the workflow

        Returns:
            str: A fully qualified URL pointing to the appropriate webhook endpoint based on the environment.
        """
        prefix = "ping.staging" if environment == "staging" else "ping"
        return f"https://{prefix}.telex.im/v1/a2a/workflows/{execution_id}"