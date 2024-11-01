import os
import json
from celery import Celery
from kombu import Queue
from datetime import timedelta
from cachetools import TTLCache
from dotenv import load_dotenv
from database import fetch_rows
from logger import logger
from Integrations import IntervalIntegration
from handlers import handle_filter_integration, handle_output_integration
from helpers import send_to_telex_channel

load_dotenv()

broker_url = os.getenv('CELERY_BROKER_URL')
backend_url = os.getenv('CELERY_BACKEND_URL')
main_queue = os.getenv('MAIN_QUEUE')

interval_integrations = IntervalIntegration()
cache = TTLCache(maxsize=500, ttl=300)

app = Celery(
    'telex_queue_processor',
    broker=broker_url,
    backend=backend_url,
)

app.conf.task_queues = (
    Queue(main_queue),
)

app.conf.beat_schedule = {
    'send-to-downstream-integrations': {
        'task': 'telex_queue_processor.send_to_downstream_integrations',
        'schedule': timedelta(seconds=100000),
    },
    'interval-task': {
        'task': 'telex_queue_processor.refetch_integrations',
        'schedule': timedelta(minutes=5),
    },
}

app.conf.timezone = 'UTC'

@app.task(name='telex_queue_processor.send_to_downstream_integrations')
def send_to_downstream_integrations():
    try:
        logger.info("Send to downstream integrations successfully.")
    except Exception as e:
        logger.error(f"Failed to write to file: {e}")

@app.task(name="telex_queue_processor.refetch_integrations")
def refetch_integratoins():
    try:
        query = f"""
    SELECT
        org_chan_int.is_active, 
        int.name, 
        int.json_url 
    FROM 
        organisation_channels_integrations AS org_chan_int 
        LEFT JOIN integrations AS int ON org_chan_int.integration_id = int.id 
        LEFT JOIN integrations_settings as int_set ON org_chan_int.integration_id = int_set.integration_id
    WHERE int.integration_type = 'i';
    """
        
        integrations = fetch_rows(query)
        interval_integrations.update_integrations(integrations)
    except Exception as e:
        logger.error(e)



@app.task(name='telex_queue_processor.handle_new_message')
def new_message_task(data):
    channel_id = data['channel_id']
    message_content = data['message_content']
    return_url = data['return_url']

    if not(channel_id):
        return "No channel id supplied, exiting early"
    
    query = f"""
SELECT
    chan_integration.org_id,
    chan_integration.channel_id,
    chan_integration.send_back,
    integrations.json_url,
    integrations.integration_type,
    ARRAY_AGG (
        CASE
            WHEN integrations.integration_type = 'm' THEN json_build_object (
                'channel_id',
                int_output_channel.int_channel_id,
                'json_url',
                (
                    SELECT json_url
                    FROM integrations sub_integration
                    WHERE
                        sub_integration.id = int_output_channel.output_id
                )
            )
        END
    ) AS integration_output_data
FROM
    organisation_channels_integrations AS chan_integration
    LEFT JOIN integration_channels AS int_output_channel ON chan_integration.channel_id = int_output_channel.channel_id
    LEFT JOIN integrations ON chan_integration.integration_id = integrations.id
    LEFT JOIN organisation_integrations AS org_integration ON chan_integration.org_id = org_integration.org_id
    AND chan_integration.integration_id = org_integration.integration_id
WHERE
    chan_integration.is_active = 't'
    AND (
        org_integration.is_active = 't'
        OR org_integration.is_active IS NULL
    )
    AND chan_integration.channel_id = %s
GROUP BY
    chan_integration.org_id,
    chan_integration.channel_id,
    chan_integration.send_back,
    integrations.json_url,
    integrations.integration_type;
"""
    cache_key = f"handle_new_message:{channel_id}"

    if cache_key in cache:
        integrations = cache[cache_key]
        print("integration in cache already lol")
    else:
        integrations = fetch_rows(query, (channel_id,))
        cache[cache_key] = integrations

    
    integrations = fetch_rows(query, (channel_id,))
    
    integrations.sort(key=lambda x: x['integration_type'] != 'm')

    send_back = False

    logger.info("Processing integration data for %s with integrations %s", channel_id, json.dumps(integrations, indent=2))

    for integration in integrations:
        if integration['send_back']:
            send_back = True

        if integration['integration_type'] == 'm':
            modified_message = handle_filter_integration(
                integration=integration,
                message_content=message_content,
            )
            message_content = modified_message
        elif integration['integration_type'] == 'o':
            handle_output_integration(
                integration=integration,
                message_content=message_content,
            )

    if send_back:
        send_to_telex_channel(return_url, message_content)

    return "Processed new task"

