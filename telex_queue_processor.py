import os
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

    integrations = fetch_rows("SELECT chan_int.org_id, chan_int.channel_id, int.json_url, int.integration_type \
FROM organisation_channels_integrations AS chan_int \
LEFT JOIN integrations AS int ON chan_int.integration_id = int.id \
WHERE chan_int.is_active = 't' \
AND chan_int.channel_id = %s", (channel_id,))
    
    integrations.sort(key=lambda x: x['integration_type'] != 'm')
    
    for integration in integrations:
        if integration['integration_type'] == 'm':
            modified_message = handle_filter_integration(
                integration=integration,
                message_type=message_type,
                message_content=message_content,
                return_url=return_url
            )
            message_content = modified_message
        else:
            handle_output_integration(
                integration=integration,
                message_type=message_type,
                message_content=message_content,
            )

    return "Processed new task"

# if __name__ == '__main__':
#     data = {"channel_id":"0192142c-5969-7a42-8f27-e27d678bfe21","message_content":{"channel_id":"0192142c-5969-7a42-8f27-e27d678bfe21","message":"\u003cp\u003eI love boobs man\u003c/p\u003e\u003cp\u003e\u003c/p\u003e","thread_id":"0192752c-11e0-7734-a01c-8ac9e58c8248","type":"message/thread","user_id":"0192142c-02cc-7a41-b8bf-d0b7dc73d91b"},"return_url":"https://api.staging.telex.im/api/v1/channels/backend-queue"}
#     new_message_task(data)

# SELECT chan_int.org_id, chan_int.channel_id, int.json_url, int.integration_type FROM organisation_channels_integrations AS chan_int LEFT JOIN integrations AS int ON chan_int.integration_id = int.id WHERE chan_int.is_active = 't' AND chan_int.channel_id = %s