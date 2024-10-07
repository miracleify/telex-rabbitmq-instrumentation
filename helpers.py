import requests
import logging

logger = logging.getLogger(__name__)

def send_to_telex_channel(data, channel_id):
    # target_url = "https://ping.staging.telex.im/v1/webhooks/backend-queue/return"
    target_url = "https://api.staging.telex.im/v1/webhooks/backend-queue/return"
    data['channel_id'] = channel_id
    
    try:
        requests.post(target_url, json=data)
    except requests.exceptions.RequestException as err:
        logger.error("An error occured sending to Telex", err)
