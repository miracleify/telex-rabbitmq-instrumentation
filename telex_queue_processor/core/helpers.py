import json
from typing import Optional, Tuple
from telex_queue_processor.models.integrations import Integration
from telex_queue_processor.models.pydantic import TelexStandardFormatModel
from telex_queue_processor.services.custom_requests import http
from telex_queue_processor.config.logger import logger
from cachetools import TTLCache

cache = TTLCache(maxsize=10_000, ttl=60)

def complete_integration_fetch(integration: Integration) -> Tuple[Optional[str], Optional[dict]]:
    try:
        res_json = None
        json_url = integration.json_url

        if json_url in cache:
            res_json = cache[json_url]
        else:
            res_json = (http.get(json_url)).json()
            cache[json_url] = res_json
        
        integration.type = res_json.get("data", {}).get("integration_type", None)
        integration.target_url = res_json.get("data", {}).get("target_url", None)
        integration.tick_url = res_json.get("data", {}).get("tick_url", None)

        if integration.setting_entry:
            integration.settings = (json.loads(integration.setting_entry)).get("settings", [])

    except Exception as e:
        logger.error(f"Failed to fetch the details of integration with json url {json_url}. ERR_TYPE {e.__class__.__name__}")
    finally:
        return integration

def send_to_telex_channel(target_url, standard_msg: TelexStandardFormatModel):
    if not target_url:
        logger.error("Target URL is missing.")
        return None

    try:
        response = http.post(target_url, json=standard_msg.model_dump())
        
        if response.status_code >= 400:
            logger.error("HTTP request failed with status %s: %s", response.status_code, response.text)
            return None

        return response.json()
    except ValueError:
        logger.error("Response content is not valid JSON: %s", response.text)
    except http.RequestException as e:
        logger.error("Request failed: %s", e)

    return None

if __name__ == "__main__":
    integration_a = Integration(channel_id="", json_url="https://profanity-checker-omega.vercel.app/api/integration")
    integration_b = Integration(channel_id="", json_url="https://fakeintegration.com/integration.json")
    
    complete_integration_fetch(integration_a)
    complete_integration_fetch(integration_b)

    print(integration_a, integration_b)