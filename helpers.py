import requests
import json
import time
from collections import defaultdict
from logger import logger

integration_details_cache = {}
cache_expiration_time = 300 

def fetch_integration_details(json_url):
    current_time = time.time()

    if json_url in integration_details_cache:
        cache_entry = integration_details_cache[json_url]

        if current_time - cache_entry["timestamp"] < cache_expiration_time:
            return {
                "target_url": cache_entry["data"]["target_url"]
            }
    
    try:
        response = requests.get(json_url)
        response_json = response.json()
        response_data = response_json['data']
        
        integration_details_cache[json_url] = {
            "data": response_data,
            "timestamp": current_time
        }
    except Exception as e:
        print("An error occured", e)

    return {
        "target_url": response_data.get('target_url', None)
    }


def send_to_filter_integration(target_url, message_content):
    if not(target_url):
        return None

    try:
        response = requests.post(target_url, data=json.dumps(message_content))
        response.raise_for_status()  
    
        return response.json()
    except ValueError: 
        logger.error("Response content is not valid JSON: %s", response.text)
        return None
    except Exception as e:
        print("An error occured", e)

def send_to_telex_channel(target_url, message_content):
    response = requests.post(target_url, data=json.dumps(message_content))
    response.raise_for_status() 
    
    try:
        return response.json()
    except ValueError: 
        logger.error("Response content is not valid JSON: %s", response.text)
        return None

def send_to_output_integration(target_url, message_content):
    response = requests.post(target_url, data=json.dumps(message_content))
    response.raise_for_status() 
    

def group_by_interval(data):
    interval_to_channel_map = {}

    for channel_config in data:
        channel_id = channel_config.get("channel_id", "")
        integration_json_url = channel_config.get("integration_json_url", "")
        integration_name = channel_config.get("integration_name", "")
        webhook_url = channel_config.get("webhook_url", "")
        channel_settings = channel_config.get("settings", [])

        prefix_to_settings = {}

        for setting in channel_settings:
            prefix = setting["prefix"]
            setting_key = setting["key"]
            setting_value = setting["value"]

            if prefix not in prefix_to_settings:
                prefix_to_settings[prefix] = {}

            if setting_key == "interval":
                prefix_to_settings[prefix]["interval"] = setting_value
            elif setting_key == "settings":
                parsed_settings = json.loads(setting_value)
                prefix_to_settings[prefix]["urls"] = parsed_settings.get("urls", [])

        for prefix, settings in prefix_to_settings.items():
            interval = settings.get("interval", "")

            if not interval:
                continue

            if interval not in interval_to_channel_map:
                interval_to_channel_map[interval] = []

            interval_to_channel_map[interval].append({
                "channel_id": channel_id,
                "integration_json": integration_json_url,
                "integration_name": integration_name,
                "webhook_endpoint": webhook_url,
                "settings": {
                    "urls": settings.get("urls", [])
                }
            })

    return interval_to_channel_map


if __name__ == "__main__":
    data = [{'channel_id': '0192584b-a98e-7ca1-af2b-48d86cc9db62', 'integration_json_url': 'https://system-integration.telex.im/uptime.json', 'integration_name': 'Uptime Monitor', 'webhook_url': 'https://ping.telex.im/v1/webhooks/466fa3d8f5e0', 'settings': [{'prefix': '0', 'key': 'interval', 'value': 'every 1 minute'}, {'prefix': '0', 'key': 'settings', 'value': '{ "urls": ["https://facebook.comy"]}'}, {'prefix': '1', 'key': 'settings', 'value': '{"urls":["https://twitter.com"]}'}, {'prefix': '1', 'key': 'interval', 'value': 'every 30 seconds'}]}]
    group_by_interval(data)
