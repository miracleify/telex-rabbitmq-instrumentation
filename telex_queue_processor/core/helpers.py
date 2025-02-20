from telex_queue_processor.services.custom_requests import http
import json
from telex_queue_processor.config.logger import logger

def send_to_filter_integration(target_url, message_content):
    if not target_url:
        logger.error("Target URL is missing.")
        return None

    try:
        response = http.post(target_url, data=json.dumps(message_content))
        
        if response.status_code >= 400:
            logger.error("HTTP request failed with status %s: %s", response.status_code, response.text)
            return None

        return response.json()
    except ValueError:
        logger.error("Response content is not valid JSON: %s", response.text)
    except http.RequestException as e:
        logger.error("Request failed: %s", e)
    
    return None

def send_to_telex_channel(target_url, message_content):
    if not target_url:
        logger.error("Target URL is missing.")
        return None

    try:
        response = http.post(target_url, data=json.dumps(message_content))
        
        if response.status_code >= 400:
            logger.error("HTTP request failed with status %s: %s", response.status_code, response.text)
            return None

        return response.json()
    except ValueError:
        logger.error("Response content is not valid JSON: %s", response.text)
    except http.RequestException as e:
        logger.error("Request failed: %s", e)

    return None

def send_to_output_integration(target_url, message_content):
    if not target_url:
        logger.error("Target URL is missing.")
        return None

    try:
        response = http.post(target_url, data=json.dumps(message_content))

        if response.status_code >= 400:
            logger.error("HTTP request failed with status %s: %s", response.status_code, response.text)
            return None

        return response.json()
    except ValueError:
        logger.error("Response content is not valid JSON: %s", response.text)
    except http.RequestException as e:
        logger.error("Request failed: %s", e)

    return None
