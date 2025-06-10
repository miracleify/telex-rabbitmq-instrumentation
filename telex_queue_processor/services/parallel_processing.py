import multiprocessing as mp
from concurrent.futures import ThreadPoolExecutor, as_completed
from telex_queue_processor.services.http_client import HttpClient
from typing import List, Dict, Any, Tuple
from telex_queue_processor.config.logger import logger
from telex_queue_processor.models.integrations import (
    Integration,
    IntegrationPayload,
    TelexStandardFormatModel,
)
from telex_queue_processor.core.database import DatabaseService
from telex_queue_processor.core.helpers import IntegrationManager
from telex_queue_processor.config.app_config import AppConfig
import requests
import json
import os

http = HttpClient()
config = AppConfig()
db_service = DatabaseService(config)
integration_manager = IntegrationManager(db_service, http)


def get_timeout() -> int:
    """
    Get timeout value based on environment
    """
    app_env = os.getenv("APP_ENV", "dev")

    if app_env == "dev":
        return 10
    elif app_env == "staging":
        return 5
    elif app_env == "prod":
        return 5
    return 1


def fetch_json(
    integration: Integration, timeout: int = None
) -> Tuple[Integration, Dict[str, Any]]:
    """
    Fetch JSON from a URL with error handling, returning both the integration and fetched data
    """
    if timeout is None:
        timeout = get_timeout()

    try:
        response = requests.get(integration.json_url, timeout=timeout)
        response.raise_for_status()
        return integration, response.json()
    except http.RequestException as e:
        logger.error(f"Error fetching {integration.json_url}: {str(e)}")
        return integration, None
    except json.JSONDecodeError as e:
        logger.error(f"Error decoding JSON from {integration.json_url}: {str(e)}")
        return integration, None


def complete_integration_fetch_in_parallel(
    integrations: List[Integration], max_workers: int = None
) -> List[Integration]:
    """
    Process multiple integrations in parallel while maintaining their relationships
    """
    max_workers = min(200, (mp.cpu_count() * 10))

    # Using a thread pool for integration count > 1
    results: List[Integration] = []
    with ThreadPoolExecutor(max_workers=max_workers) as executor:
        # Submit all tasks
        future_to_integration = {
            executor.submit(integration_manager.complete_integration_fetch, integration): integration
            for integration in integrations
        }

        # Process completed tasks as they finish
        for future in as_completed(future_to_integration):
            integration = future.result()
            results.append(integration)

    return results


def send_data_to_integration(target_url, payload):
    try:
        res = http.post(
            target_url,
            headers={"Content-Type": "application/json"},
            data=payload,
            allow_redirects=True,
        )
        if res.ok:
            logger.info(f"Sent payload to {target_url}: {payload}")
        else:
            logger.error(
                f"Failed to send payload {payload} to {target_url} - Status: {res.status_code} - {res.text}"
            )
    except Exception as e:
        logger.error(f"Exception sending to {target_url}: {e}")


def validate_integration(
    integration: Integration, message_content: TelexStandardFormatModel
) -> IntegrationPayload:
    combined = {**integration.model_dump(), **message_content.model_dump()}
    if not (integration.is_oauth):
        del combined["auth_settings"]

    validated_integration = IntegrationPayload(**combined)

    return validated_integration


# TODO: Decide if we should skip processing if the message in message_content is empty
def send_to_integrations(
    message_content: TelexStandardFormatModel,
    integrations: List[Integration],
    max_workers=10,
):
    if len(integrations) == 1:
        integration = integrations[0]
        validated_integration = validate_integration(integration, message_content)
        send_data_to_integration(
            integration.target_url, validated_integration.model_dump_json()
        )
        return

    with ThreadPoolExecutor(max_workers=max_workers) as executor:
        for integration in integrations:
            try:
                # integration should come first so that message_content overwrites any value that might be present
                validated_integration = validate_integration(integration, message_content)
                executor.submit(
                    send_data_to_integration,
                    integration.target_url,
                    validated_integration.model_dump_json(),
                )
            except Exception as e:
                logger.error(
                    f"Failed to validate integration: {integration.json_url}. Error: {e}"
                )
                continue
