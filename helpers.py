import requests
import json
from logger import logger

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
    

