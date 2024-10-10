from celery import Celery
from kombu import Queue
from dotenv import load_dotenv
import os
import logging
import requests
import json
from database import fetch_rows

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

@app.task(name='telex_queue_processor.handle_new_message')
def filter_task(data):
    channel_id = data['channel_id']
    message_content = data['message_content']

    integrations = fetch_rows("SELECT * FROM organisation_channels_integrations AS chan_int LEFT JOIN integration_settings AS int_set ON chan_int.integration_id = int_set.id WHERE chan_int.channel_id = %s", (channel_id,))

    try:
        response = requests.post("https://system-integration.telex.im/profanityfilter", json=payload)
        response_json = response.json()
        response_json['channel_id'] = channel_id

        # send_to_telex_channel(response_json)

    except requests.exceptions.HTTPError as err:
        logger.error("Could not send data to integration", err)

    return "Processed filter task"
