import os
import json
from celery import Celery
from kombu import Queue
from dotenv import load_dotenv
from database import fetch_rows
from logger import logger
from handlers import handle_filter_integration, handle_output_integration

load_dotenv()

broker_url = os.getenv('CELERY_BROKER_URL')
backend_url = os.getenv('CELERY_BACKEND_URL')
main_queue = os.getenv('MAIN_QUEUE')

app = Celery(
    'telex_queue_processor',
    broker=broker_url,
    backend=backend_url,
)

app.conf.task_queues = (
    Queue(main_queue),
)

@app.task(name='telex_queue_processor.handle_new_message')
def new_message_task(data):
    channel_id = data['channel_id']
    message_content = data['message_content']
    return_url = data['return_url']
    message_type = message_content['type']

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

    integrations = fetch_rows(query, (channel_id,))
    
    integrations.sort(key=lambda x: x['integration_type'] != 'm')

    logger.info("Processing integration data for %s with integrations %s", channel_id, json.dumps(integrations, indent=2))

    for integration in integrations:
        if integration['integration_type'] == 'm':
            modified_message = handle_filter_integration(
                integration=integration,
                message_content=message_content,
                return_url=return_url
            )
            message_content = modified_message
        else:
            handle_output_integration(
                integration=integration,
                message_content=message_content,
                return_url=return_url
            )

    return "Processed new task"

