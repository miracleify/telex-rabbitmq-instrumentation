import requests
import threading
import json
import time
from helpers import send_to_filter_integration
from services.fetch_integration_details import fetch_integration_details
from logger import logger

json_url_cache_expiry = 3600 # 1 hour
json_url_cache = {}

def preprocess(integration, integration_settings, message_content):
    integration_details = fetch_integration_details(integration.get('json_url', ''))
    integration_target_url = integration_details.get('target_url', None)

    if not integration_target_url:
        return None, None

    formatted_settings = dict()
    
    if integration_settings:
        try:
            integration_settings = json.loads(integration_settings)
            integration_settings = integration_settings.get("settings", None)

            if isinstance(integration_settings, list):
                for setting in integration_settings:
                    label_field = setting.get("label", None)
                    if label_field:
                        formatted_settings[label_field] = setting.get("default", None)
            else:
                logger.warning("Integration settings is not a list, skipping processing.")

        except json.JSONDecodeError as e:
            logger.error(f"Failed to decode integration settings JSON: {e}")


    # integration_settings.update({"organisation_id": integration.get('org_id', None), "channel_id": integration.get('channel_id', None)})
    # logger.info("Integration settings is %s", json.dumps(formatted_settings, indent=4))

    integration_request_object = {
        "message_content": message_content,
        "settings": formatted_settings if len(formatted_settings.keys()) else integration_settings
    }
    
    return integration_target_url, integration_request_object

def send_message(output_details, org_id, message_content):
    json_url = output_details["json_url"]
    target_channel_url = None

    try:
        current_time = time.time()
        if json_url in json_url_cache and (current_time - json_url_cache[json_url]['timestamp'] < json_url_cache_expiry):
            target_channel_url = json_url_cache[json_url]['url']
        else:
            integration_details = requests.get(json_url)
            if integration_details.status_code != 200:
                logger.error(f"Failed to fetch integration details from {json_url}: {integration_details.status_code}")
                return  

            integration_data = integration_details.json()
            target_channel_url = integration_data['data']['target_channel_url']
            json_url_cache[json_url] = {
                'url': target_channel_url,
                'timestamp': current_time
            }

        request_obj = {
            "message_content": message_content,
            "settings": {
                "organisation_id": org_id,
                "channel_id": output_details["channel_id"]
            }
        }
        
        response = requests.post(target_channel_url, data=json.dumps(request_obj))
        if response.status_code != 200:
            logger.error(f"Failed to send message to {target_channel_url} with request body {json.dumps(request_obj)}: {response.status_code}")

    except Exception as e:
        logger.error(f"An error occurred while sending message: {e}")

def send_to_output_channels(org_id, integration_output_data, message_content):
    for output_details in integration_output_data:
        thread = threading.Thread(target=send_message, args=(output_details, org_id, message_content))
        thread.start()

def handle_filter_integration(integration, integration_settings, message_content):
    integration_target_url, integration_request_object = preprocess(integration, integration_settings, message_content)

    if integration_target_url == None:
        logger.error(f"Target URL not found for integration")
        return message_content
    
    try:
        response = send_to_filter_integration(integration_target_url, integration_request_object)
        if response:
            message_content['message'] = response.get('message', None)

            output_thread = threading.Thread(target=send_to_output_channels, args=(integration.get('org_id', None), integration.get('integration_output_data', []), message_content))
            output_thread.start()
    except Exception as e:
        logger.error(f"Error in handle_filter_integration: {e}")
    finally:
        return message_content
    
def send_output_integration_message(integration_target_url, integration_request_object):
    response = requests.post(integration_target_url, data=json.dumps(integration_request_object))
    response.raise_for_status()


def handle_output_integration(integration, integration_settings, message_content):
    integration_target_url, integration_request_object = preprocess(integration, integration_settings, message_content)

    thread = threading.Thread(target=send_output_integration_message, args=(integration_target_url, integration_request_object))
    thread.start()
