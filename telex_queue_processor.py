import os
import json
import requests
import redis
from celery import Celery
from kombu import Queue
from datetime import timedelta
from cachetools import TTLCache
from dotenv import load_dotenv
from database import fetch_rows
from logger import logger
from handlers import handle_filter_integration, handle_output_integration
from helpers import send_to_telex_channel
from services.fetch_integration_details import fetch_integration_details
from services.group_by_interval import group_by_interval

load_dotenv()

broker_url = os.getenv('CELERY_BROKER_URL')
backend_url = os.getenv('CELERY_BACKEND_URL')
main_queue = os.getenv('MAIN_QUEUE')
redis_port = os.getenv('REDIS_PORT')
redis_db = os.getenv('REDIS_DB')

cache = TTLCache(maxsize=500, ttl=300)

app = Celery(
    'telex_queue_processor',
    broker=broker_url,
    backend=backend_url,
)

redis_client = redis.Redis(host='localhost', port=redis_port, db=redis_db)

app.conf.timezone = 'UTC'

app.conf.task_default_queue = main_queue

app.conf.beat_schedule = {
    'interval-task': {
        'task': 'telex_queue_processor.refetch_integrations',
        'schedule': timedelta(minutes=1),
    },
    "job-1-minute": {
        "task": "telex_queue_processor.send_to_integration",
        "schedule": timedelta(minutes=1),
        "args": ["job_1_minute"]
    },
    "job-5-minutes": {
        "task": "telex_queue_processor.send_to_integration",
        "schedule": timedelta(minutes=5),
        "args": ["job_5_minutes"]
    },
    "job-30-minutes": {
        "task": "telex_queue_processor.send_to_integration",
        "schedule": timedelta(minutes=30),
        "args": ["job_30_minutes"]
    },
    "job-1-hour": {
        "task": "telex_queue_processor.send_to_integration",
        "schedule": timedelta(hours=1),
        "args": ["job_1_hour"]
    },
    "job-6-hours": {
        "task": "telex_queue_processor.send_to_integration",
        "schedule": timedelta(hours=6),
        "args": ["job_6_hours"]
    },
    "job-12-hours": {
        "task": "telex_queue_processor.send_to_integration",
        "schedule": timedelta(hours=12),
        "args": ["job_12_hours"]
    },
    "job-24-hours": {
        "task": "telex_queue_processor.send_to_integration",
        "schedule": timedelta(hours=24),
        "args": ["job_24_hours"]
    }
}


@app.task(name="telex_queue_processor.refetch_integrations")
def refetch_integrations():
    try:
        query = f"""
SELECT
    chan_int_set.channel_id,
    int.json_url AS integration_json_url,
    int.name AS integration_name,
    webhooks.webhook_url,
    JSON_AGG(
        JSON_BUILD_OBJECT(
            'prefix', SUBSTRING(form_field_label FROM '^[0-9]+'),
            'key', SUBSTRING(form_field_label FROM '^[0-9]+_(.*)$'),
            'value', form_field_value
        )
    ) AS settings
FROM 
    channel_integration_settings AS chan_int_set
    LEFT JOIN integrations AS int ON int.id = chan_int_set.integration_id
    LEFT JOIN webhooks ON webhooks.channel_id = chan_int_set.channel_id
    LEFT JOIN organisation_channels_integrations AS org_chan_int 
        ON org_chan_int.integration_id = chan_int_set.integration_id
        AND org_chan_int.channel_id = chan_int_set.channel_id
WHERE 
    org_chan_int.is_active = true
GROUP BY 
    integration_json_url,
    integration_name,
    webhooks.webhook_url,
    chan_int_set.channel_id;
    """

        rows = fetch_rows(query)
        grouped_data = group_by_interval(rows)
        redis_client.set('interval_integrations', json.dumps(grouped_data))

    except Exception as e:
        logger.error(e)

@app.task(name='telex_queue_processor.send_to_integration')
def send_to_integration(job_id):
    job_to_interval = {
        "job_1_minute": "every 1 minute",
        "job_5_minutes": "every 5 minutes",
        "job_30_minutes": "every 30 minutes",
        "job_1_hour": "every 1 hour",
        "job_6_hours": "every 6 hours",
        "job_12_hours": "every 12 hours",
        "job_24_hours": "every 24 hours",
    }

    interval_integrations = json.loads(redis_client.get('interval_integrations') or '{}')

    interval = job_to_interval.get(job_id)
    if not interval:
        print(f"No interval mapping found for job_id {job_id}")
        return
    
    if not(interval_integrations):
        print("no data yet in interval_integration")
        return
    
    # Retrieve the channel information for the interval
    interval_data = interval_integrations.get(interval)
    if not interval_data:
        print(f"No data found for interval {interval}")
        return
    
    for channel_data in interval_data:
        integration_json_url = channel_data['integration_json']
        integration_name = channel_data['integration_name']
        webhook_url = channel_data["webhook_endpoint"]
        settings = channel_data['settings']

        webhook_payload = {
            "event_name": job_id,
            "username": integration_name,
            "status": "success"
        }

        try:
            integration_details = fetch_integration_details(integration_json_url)
            target_url = integration_details.get('target_url', '')

            integration_res = requests.post(target_url, json.dumps(settings))
            integration_res.raise_for_status()
            integration_res_json = integration_res.json()

            webhook_payload['message'] = json.dumps(integration_res_json)

            # change to post
            channel_webhook_res = requests.get(webhook_url, params=webhook_payload)
            channel_webhook_res.raise_for_status()
            
        except Exception as e:
            logger.error("An error occured", e)


@app.task(name='telex_queue_processor.handle_new_message')
def new_message_task(data):
    channel_id = data['channel_id']
    message_content = data['message_content']
    return_url = data['return_url']

    if not(channel_id):
        return "No channel id supplied, exiting early"
    
    query = f"""
SELECT DISTINCT ON (oci.integration_id, oci.channel_id) 
    oci.*, 
    cis.setting_entry,
    oi.json_url
FROM "organisation_channels_integrations" AS oci
LEFT JOIN "custom_integrations_settings" AS cis 
    ON cis.integration_id = oci.integration_id
LEFT JOIN "organisation_integrations" AS oi 
    ON oci.integration_id = oi.integration_id
WHERE oci.channel_id = %s
    AND oi.json_url IS NOT NULL
    AND oci.is_active = '1'
ORDER BY oci.integration_id, oci.channel_id, oci.updated_at DESC;
"""

    cache_key = f"handle_new_message:{channel_id}"

    if cache_key in cache:
        integrations = cache[cache_key]
        print("integration in cache already lol")
    else:
        integrations = fetch_rows(query, (channel_id,))
        cache[cache_key] = integrations

    
    integrations = fetch_rows(query, (channel_id,))
    integrations.sort(key=lambda x: x.get('integration_type', None) != 'm')

    send_back = False

    logger.info("Processing integration data for channel with id: %s", channel_id)

    for integration in integrations:
        if integration['send_back']:
            send_back = True

        # supporting new changes of having integration type in json
        integration_type = integration.get("integration_type", None)
        integration_settings = integration.get("setting_entry", None)


        if not(integration_type):
            json_url = integration.get("json_url", None)
            if json_url:
                integration_details = fetch_integration_details(json_url)
                logger.info("json details %s", json.dumps(integration_details))
                integration_type_from_json = integration_details.get("integration_type", None)

                if integration_type_from_json == 'modifier':
                    integration_type = 'm'
                elif integration_type_from_json == 'output':
                    integration_type = 'o'

        logger.info("Integration type: %s", integration_type)
        

        if integration_type == 'm':
            modified_message = handle_filter_integration(
                integration=integration,
                integration_settings=integration_settings,
                message_content=message_content,
            )
            logger.info("Message after passing through integration %s is %s", json_url, json.dumps(modified_message))
            message_content = modified_message
        elif integration_type == 'o':
            handle_output_integration(
                integration=integration,
                integration_settings=integration_settings,
                message_content=message_content,
            )

    if send_back:
        logger.info("Finished processing message. Output is %s", json.dumps(message_content))
        send_to_telex_channel(return_url, message_content)

    return "Finished processing task"

