import os
import json
import requests
import redis
from celery import Celery
from kombu import Queue
from datetime import timedelta
from cachetools import TTLCache
from dotenv import load_dotenv
from telex_queue_processor.core.database import fetch_rows
from telex_queue_processor.config.logger import logger
from telex_queue_processor.core.handlers import handle_filter_integration, handle_output_integration
from telex_queue_processor.core.helpers import send_to_telex_channel
from services.fetch_integration_details import fetch_integration_details
from services.group_by_interval import group_by_interval
from telex_queue_processor.models.integrations import Integration
from telex_queue_processor.services.parallel_processing import process_integrations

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
        logger.info(f"No interval mapping found for job_id {job_id}")
        return
    
    if not(interval_integrations):
        logger.info("no data yet in interval_integration")
        return
    
    # Retrieve the channel information for the interval
    interval_data = interval_integrations.get(interval)
    if not interval_data:
        logger.info(f"No data found for interval {interval}")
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


@app.task(name='telex_queue_processor.handle_new_message', max_retries=1, default_retry_delay=1)
def new_message_task(data):
    channel_id = data['channel_id']
    message_content = data['message_content']
    return_url = data['return_url']


    if not(channel_id):
        return "No channel id supplied, exiting early"
    
    query = f"""
SELECT DISTINCT ON (oci.integration_id, oci.channel_id) 
    oci.is_active, 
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
    
    integrations = fetch_rows(query=query, model_class=Integration, params=(channel_id,))
    
    # Get both integrations and their JSON content while maintaining the relationship
    integration_results = process_integrations(integrations)
    
    modifier_integrations = []
    interval_integrations = []

    for integration, json_content in integration_results:
        if json_content is None:
            continue
            
        data = json_content.get("data", None)
        if not data:
            continue

        if data.get("integration_type") == "modifier":
            modifier_integrations.append({
                "target_url": data.get("target_url", None),
                "setting_entry": integration.setting_entry,  
                "is_active": integration.is_active
            })
        elif data.get("integration_type") == "interval":
            pass  # TODO: figure out this later


    for integration in modifier_integrations:
        if not(integration.get("target_url")): continue

        target_url = integration.get("target_url")

        request_object = {
            "message": message_content.get("message", ""),
            "settings": json.loads(integration.get("setting_entry", "{}"))
        }

        try:
            response = requests.post(target_url, json=request_object, headers={"Content-Type": "application/json"})

            if response.status_code != 200:
                logger.error(f"Failed to send message to {target_url} with request body {json.dumps(request_object)}: {response.text} - {response.status_code}")
                continue
        except:
            logger.error(f"Integration failed: {str(e)}")

        try:
            response_json = response.json()
            message_content["message"] = response_json.get("message")
        except:
            logger.error(f"Failed to parse integration response as JSON")
            continue

    if len(modifier_integrations):
        send_to_telex_channel(return_url, message_content)

    return "Finished processing new message task"

