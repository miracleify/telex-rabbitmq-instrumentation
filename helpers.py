import requests
import json
import time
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
    

if __name__ == "__main__":
    message_content = {
        "message_content": {
            "event_name": "Profanity",
            "message": "fuck them all shit mumu fool cucksucker motherfucker dick pussy",
            "status": "success",
            "username": "Bro"
        },
        "settings": {
            "API_KEY": "SOMETHING"
        }
    }

    print(send_to_filter_integration("https://system-integration.telex.im/profanityfilter", message_content))

    print(fetch_integration_details("https://system-integration.telex.im/profanity-filter.json"))
