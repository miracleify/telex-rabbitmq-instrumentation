import requests
import json
from logger import logger

def fetch_integration_details(json_url):
    response = requests.get(json_url)
    response_json = response.json()
    response_data = response_json['data']

    return {
        "target_url": response_data['target_url']
    }


def send_to_filter_integration(target_url, message_content):
    try:
        response = requests.post(target_url, data=json.dumps(message_content))
        response.raise_for_status()  
        
        try:
            return response.json()
        except ValueError: 
            logger.error("Response content is not valid JSON: %s", response.text)
            return None
    
    except requests.HTTPError as err:
        logger.error("Failed to send data to integration", err)


def send_to_telex_channel(target_url, message_content):
    try:
        response = requests.post(target_url, data=json.dumps(message_content))
        response.raise_for_status() 
        
        try:
            return response.json()
        except ValueError: 
            logger.error("Response content is not valid JSON: %s", response.text)
            return None
    
    except requests.HTTPError as err:
        logger.error("Failed to send data to integration", err)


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