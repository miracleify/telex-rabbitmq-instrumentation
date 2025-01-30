import time
import requests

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
        "target_url": response_data.get('target_url', None),
        "integration_type": response_data.get('integration_type', None)
    }
