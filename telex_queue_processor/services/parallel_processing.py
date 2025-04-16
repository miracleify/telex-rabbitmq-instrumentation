import multiprocessing as mp
from concurrent.futures import ThreadPoolExecutor, as_completed
from telex_queue_processor.services.custom_requests import http
from typing import List, Dict, Any, Tuple
from telex_queue_processor.config.logger import logger
from telex_queue_processor.models.integrations import (
    Integration,
    IntegrationPayload,
    TelexStandardFormatModel,
)
from functools import partial
from cachetools import TTLCache
import requests
import json
import os

json_cache = TTLCache(maxsize=5000, ttl=60)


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


def process_filter_integrations(
    integrations: List[Integration], max_workers: int = None
) -> List[Tuple[Integration, Dict]]:
    """
    Process multiple integrations in parallel while maintaining their relationships
    """
    max_workers = min(200, (mp.cpu_count() * 10))

    timeout = get_timeout()
    logger.info(f"Using timeout of {timeout} seconds based on environment")

    # Using a thread pool for integration count > 1
    results = []
    with ThreadPoolExecutor(max_workers=max_workers) as executor:
        # Submit all tasks
        future_to_integration = {
            executor.submit(fetch_json, integration, timeout): integration
            for integration in integrations
        }

        # Process completed tasks as they finish
        for future in as_completed(future_to_integration):
            integration = future_to_integration[future]
            try:
                integration, data = future.result()
                results.append((integration, data))
                if data is not None:
                    logger.info(f"Successfully fetched {integration.json_url}")
            except Exception as e:
                logger.error(
                    f"Exception occurred while processing {integration.json_url}: {str(e)}"
                )
                results.append((integration, None))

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
            logger.info(f"Sent payload to {target_url}: {json.dumps(payload)}")
        else:
            logger.error(
                f"Failed to send to {target_url} - Status: {res.status_code} - {res.text}"
            )
    except Exception as e:
        logger.error(f"Exception sending to {target_url}: {e}")


# TODO: Decide if we should skip processing if the message in message_content is empty
def send_to_output_integrations(
    message_content: TelexStandardFormatModel, output_integrations, max_workers=10
):
    with ThreadPoolExecutor(max_workers=max_workers) as executor:
        for integration in output_integrations:
            try:
                payload = {
                    "message": message_content.message,
                    "settings": integration.settings or [],
                    "channel_id": integration.channel_id,
                    "thread_id": message_content.thread_id,
                    "org_id": message_content.org_id,
                    "auth_settings": integration.auth_settings,
                    "media": message_content.media,
                    "is_dm": message_content.is_dm,
                    "user_type": "user" if message_content.user_id else "bot",
                }
                validated_integration = IntegrationPayload(**payload)
                executor.submit(
                    send_data_to_integration,
                    integration.target_url,
                    validated_integration.model_dump_json(),
                )
            except Exception as e:
                logger.error(
                    f"Failed to validate integration: {json.dumps(integration)}. Error: {e}"
                )
                continue


def send_to_interval_integrations(
    message_content: TelexStandardFormatModel, interval_integrations, max_workers=10
):
    with ThreadPoolExecutor(max_workers=max_workers) as executor:
        for integration in interval_integrations:
            try:
                payload = {
                    "message": message_content.message,
                    "settings": integration.settings or [],
                    "channel_id": integration.channel_id,
                    "thread_id": message_content.thread_id,
                    "org_id": message_content.org_id,
                    "auth_settings": integration.auth_settings,
                    "media": message_content.media,
                    "is_dm": message_content.is_dm,
                    "user_type": "user" if message_content.user_id else "bot",
                }

                validated_integration = IntegrationPayload(**payload)
                executor.submit(
                    send_data_to_integration,
                    integration.target_url,
                    validated_integration.model_dump_json(),
                )
            except Exception as e:
                logger.error(
                    f"Failed to validate integration: {json.dumps(integration)}. Error: {e}"
                )
                continue
