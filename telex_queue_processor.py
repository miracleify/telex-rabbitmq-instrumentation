from celery import Celery
from kombu import Queue
from dotenv import load_dotenv
import os
from database import fetch_rows
from helpers import fetch_integration_details, send_to_filter_integration, send_to_telex_channel
from helpers import send_to_output_integration
from logger import logger
from dag import Dag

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
    

    # integration_graph = Dag(integrations)
    # integration_graph.print_graph()

    for integration in integrations:
        integration_details = fetch_integration_details(integration['json_url'])
        integration_target_url = integration_details['target_url']

        integration_request_object = {
            "message_content": message_content,
            "settings": {
                "organisation_id": integration['org_id'],
                "channel_id": integration['channel_id']
            }
        }

        if integration['integration_type'] == 'filter':
            try:
                response = send_to_filter_integration(integration_target_url, integration_request_object)
                
                if response:
                    if message_type == 'message/thread' or message_type == 'message':
                        message_content['message'] = response['message']
                        send_to_telex_channel(return_url, message_content)
                    elif message_type == 'webhook':
                        send_to_telex_channel(return_url, response)
            except:
                pass
        else:
            send_to_output_integration(integration_target_url, integration_request_object)

    return "Processed new task"

# if __name__ == '__main__':
#     data = {"channel_id":"0192142c-5969-7a42-8f27-e27d678bfe21","message_content":{"channel_id":"0192142c-5969-7a42-8f27-e27d678bfe21","message":"\u003cp\u003eI love boobs man\u003c/p\u003e\u003cp\u003e\u003c/p\u003e","thread_id":"0192752c-11e0-7734-a01c-8ac9e58c8248","type":"message/thread","user_id":"0192142c-02cc-7a41-b8bf-d0b7dc73d91b"},"return_url":"https://api.staging.telex.im/api/v1/channels/backend-queue"}
#     new_message_task(data)
