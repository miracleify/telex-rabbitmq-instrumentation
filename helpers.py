import requests
import json
import logging

logger = logging.getLogger(__name__)

def send_to_telex_channel(payload):
    target_url = "https://api.telex.im/v1/webhooks/backend-queue/return"

    try:
        requests.post(target_url, json=payload)
    except requests.exceptions.RequestException as err:
        logger.error("An error occured sending to Telex", err)
