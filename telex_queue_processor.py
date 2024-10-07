from celery import Celery
from kombu import Queue
from dotenv import load_dotenv
import os
import logging
import requests
from helpers import send_to_telex_channel

logger = logging.getLogger(__name__)

load_dotenv()

broker_url = os.getenv('CELERY_BROKER_URL')
backend_url = os.getenv('CELERY_BACKEND_URL')

app = Celery(
    'telex_queue_processor',
    broker=broker_url,
    backend=backend_url,
)

app.conf.task_queues = (
    Queue('telex_integrations'),
)

@app.task(name='telex_queue_processor.filter_integrations')
def filter_task(data):
    target_url = data['integration']['target_url']

    payload = {
        "message_content": data['message_content'],
        "settings": data['settings']
    }

    channel_id = data['channel']
    
    try:
        response = requests.post(target_url, json=payload)
        response_data = response.json()

        send_to_telex_channel(response_data, channel_id)
    except requests.exceptions.HTTPError as err:
        logger.error("Could not send data to integration", err)

    
    return "Processed filter task"

@app.task(name='telex_queue_processor.output_integrations')
def output_task(data):
    target_url = data['integration']['target_url']
    
    payload = {
        "message_content": data['message_content'],
        "settings": data['settings']
    }

    try:
        requests.post(target_url, json=payload)
    except requests.exceptions.RequestException as err:
        logger.error("Could not send data to integration", err)
