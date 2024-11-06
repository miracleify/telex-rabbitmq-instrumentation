import os
import json
import requests
from celery import Celery
from kombu import Queue
from datetime import timedelta
from cachetools import TTLCache
from dotenv import load_dotenv
from database import fetch_rows
from logger import logger
from handlers import handle_filter_integration, handle_output_integration
from helpers import send_to_telex_channel, group_by_interval

load_dotenv()

broker_url = os.getenv('CELERY_BROKER_URL')
backend_url = os.getenv('CELERY_BACKEND_URL')
main_queue = os.getenv('MAIN_QUEUE')

cache = TTLCache(maxsize=500, ttl=300)

app = Celery(
    'telex_queue_processor',
    broker=broker_url,
    backend=backend_url,
)

interval_integrations = {}

app.conf.timezone = 'UTC'

app.conf.task_default_queue = main_queue

app.conf.beat_schedule = {
    'interval-task': {
        'task': 'telex_queue_processor.refetch_integrations',
        'schedule': timedelta(minutes=1),
    },
    "job-10-seconds": {
        "task": "telex_queue_processor.send_to_integration",
        "schedule": timedelta(seconds=10),
        "args": ["job_10_seconds"]
    },
    "job-30-seconds": {
        "task": "telex_queue_processor.send_to_integration",
        "schedule": timedelta(seconds=30),
        "args": ["job_30_seconds"]
    },
    "job-1-minute": {
        "task": "telex_queue_processor.send_to_integration",
        "schedule": timedelta(minutes=1),
        "args": ["job_1_minute"]
    },
    # "job-2-minutes": {
    #     "task": "telex_queue_processor.send_to_integration",
    #     "schedule": timedelta(minutes=2),
    #     "args": ["job_2_minutes"]
    # },
    # "job-5-minutes": {
    #     "task": "telex_queue_processor.send_to_integration",
    #     "schedule": timedelta(minutes=5),
    #     "args": ["job_5_minutes"]
    # },
    # "job-10-minutes": {
    #     "task": "telex_queue_processor.send_to_integration",
    #     "schedule": timedelta(minutes=10),
    #     "args": ["job_10_minutes"]
    # },
    # "job-15-minutes": {
    #     "task": "telex_queue_processor.send_to_integration",
    #     "schedule": timedelta(minutes=15),
    #     "args": ["job_15_minutes"]
    # },
    # "job-30-minutes": {
    #     "task": "telex_queue_processor.send_to_integration",
    #     "schedule": timedelta(minutes=30),
    #     "args": ["job_30_minutes"]
    # },
    # "job-1-hour": {
    #     "task": "telex_queue_processor.send_to_integration",
    #     "schedule": timedelta(hours=1),
    #     "args": ["job_1_hour"]
    # }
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

        global interval_integrations

        rows = fetch_rows(query)
        interval_integrations = group_by_interval(rows)

    except Exception as e:
        logger.error(e)


monitored_urls = {
    "every 10 seconds": [
        {"target": "https://system-integration.telex.im/uptime-monitor/", "url": "https://webhook.site/da88e6e2-df37-4b38-a689-6763ece3f81d", "interval": "every 10 seconds"},
    ],
    "every 30 seconds": [
        {"target": "https://system-integration.telex.im/uptime-monitor/", "url": "https://webhook.site/da88e6e2-df37-4b38-a689-6763ece3f81d", "interval": "every 30 seconds"},
    ],
    "every 1 minute": [
        {"target": "https://system-integration.telex.im/uptime-monitor/", "url": "https://twitter.com", "interval": "every 1 minute"},
        {"target": "https://system-integration.telex.im/uptime-monitor/", "url": "https://aiforhomework.com", "interval": "every 1 minute"},
    ],
    "every 10 minutes": [
        {"target": "https://system-integration.telex.im/uptime-monitor/", "url": "https://osinachi.me", "interval": "every 10 minutes"},
    ],
    "every 1 hour": [
        {"target": "https://system-integration.telex.im/uptime-monitor/", "url": "https://facebook.com", "interval": "every 1 hour"},
    ],
    "every 15 minutes": [
        {"target": "https://system-integration.telex.im/uptime-monitor/", "url": "https://telex.im", "interval": "every 15 minutes"},
    ],
    "every 2 minutes": [
        {"target": "https://system-integration.telex.im/uptime-monitor/", "url": "https://remote.bingo", "interval": "every 2 minutes"},
    ],
    "every 30 minutes": [
        {"target": "https://system-integration.telex.im/uptime-monitor/", "url": "https://delve.fun", "interval": "every 30 minutes"},
        {"target": "https://system-integration.telex.im/uptime-monitor/", "url": "https://hng.tech", "interval": "every 30 minutes"},
    ],
    "every 5 minutes": [
        {"target": "https://system-integration.telex.im/uptime-monitor/", "url": "https://tifi.tv", "interval": "every 5 minutes"},
    ],
}

@app.task(name='telex_queue_processor.send_to_integration')
def send_to_integration(job_id):
    job_to_interval = {
        "job_10_seconds": "every 10 seconds",
        "job_30_seconds": "every 30 seconds",
        "job_1_minute": "every 1 minute",
        "job_2_minutes": "every 2 minutes",
        "job_5_minutes": "every 5 minutes",
        "job_10_minutes": "every 10 minutes",
        "job_15_minutes": "every 15 minutes",
        "job_30_minutes": "every 30 minutes",
        "job_1_hour": "every 1 hour",
        "job_6_hours": "every 6 hours",
        "job_daily_6pm": "every day at 6 pm",
        "job_daily_12am": "every day at 12 am",
    }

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
            res = requests.get(integration_json_url)
            res.raise_for_status()
            res_json = res.json()
            target_url = res_json.get('data', {}).get('target_url')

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

