from helpers import fetch_integration_details, send_to_filter_integration, send_to_telex_channel
from helpers import send_to_output_integration
from logger import logger

def preprocess(integration, message_content):
    integration_details = fetch_integration_details(integration['json_url'])
    integration_target_url = integration_details['target_url']

    integration_request_object = {
        "message_content": message_content,
        "settings": {
            "organisation_id": integration['org_id'],
            "channel_id": integration['channel_id']
        }
    }
    return integration_target_url, integration_request_object

def handle_filter_integration(integration, message_type, message_content, return_url):
    integration_target_url, integration_request_object = preprocess(integration, message_content)

    try:
        response = send_to_filter_integration(integration_target_url, integration_request_object)

        if response:
            message_content['message'] = response['message']
            send_to_telex_channel(return_url, message_content)
    except:
        pass
    finally:
        return message_content

def handle_output_integration(integration, message_type, message_content):
    integration_target_url, integration_request_object = preprocess(integration, message_content)


    send_to_output_integration(integration_target_url, integration_request_object)
    
