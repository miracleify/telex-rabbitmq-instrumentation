import time
from telex_queue_processor.services.http_client import HttpClient
from cachetools import TTLCache
from telex_queue_processor.config.logger import logger

integration_details_cache = TTLCache(maxsize=100, ttl=300)

http = HttpClient()

def fetch_integration_details(json_url):
    if json_url in integration_details_cache:
        cache_entry = integration_details_cache[json_url]
        return {
            "target_url": cache_entry.get("target_url"),
            "integration_type": cache_entry.get("integration_type"),
        }

    try:
        response = http.get(json_url)
        if response.status_code != 200:
            logger.error(
                f"Failed to fetch data from {json_url} with status code {response.status_code}"
            )
            return {}

        response_json = response.json()
        response_data = response_json["data"]

        integration_details_cache[json_url] = response_data

        return {
            "target_url": response_data.get("target_url", None),
            "integration_type": response_data.get("integration_type", None),
        }

    except Exception as e:
        logger.error(f"An error occurred while fetching data from {json_url}: {e}")
        return {}
