import json
from pydantic import ValidationError
from cronsim import CronSim
import requests
from telex_queue_processor.services.custom_requests import http
from celery import Celery
from datetime import datetime, timedelta
from dotenv import load_dotenv
from concurrent.futures import ThreadPoolExecutor, as_completed, wait
from telex_queue_processor.config.decorators import safe_execution
from telex_queue_processor.config.utils import get_return_url
from telex_queue_processor.core.database import fetch_rows
from telex_queue_processor.config.logger import logger
from telex_queue_processor.core.helpers import complete_integration_fetch, send_to_telex_channel
from telex_queue_processor.models.integrations import Integration
from telex_queue_processor.models.pydantic import TelexStandardFormatModel
from telex_queue_processor.services.env import validate_environment
from telex_queue_processor.services.parallel_processing import process_filter_integrations, send_to_output_integrations, send_to_interval_integrations
from telex_queue_processor.services.redis import get_redis_client
from telex_queue_processor.queries.integrations import fetch_integration_by_channel_id, fetch_integration_by_webhook_slug, fetch_interval_integrations

load_dotenv()
env_vars = validate_environment()

broker_url = env_vars['CELERY_BROKER_URL']
backend_url = env_vars['CELERY_BACKEND_URL']
main_queue = env_vars['MAIN_QUEUE']
app_env = env_vars['APP_ENV']

app = Celery(
    'telex_queue_processor',
    broker=broker_url
)

redis_client = get_redis_client()

app.conf.timezone = 'Africa/Lagos'
app.conf.task_ignore_result = True
app.conf.task_default_queue = main_queue

app.conf.beat_schedule = {
    'refetch-interval-integrations': {
        'task': 'telex_queue_processor.refetch_integrations',
        'schedule': timedelta(minutes=1),
    },
    "execute-interval-integrations": {
        "task": "telex_queue_processor.execute_interval_integrations",
        "schedule": timedelta(minutes=1)
    },
}

@app.task(name="telex_queue_processor.refetch_integrations")
@safe_execution
def refetch_integrations():
    query = fetch_interval_integrations

    rows = fetch_rows(query=query, model_class=Integration)
    logger.info(f"The number of rows fetched is {len(rows)}")
    integration_results = process_filter_integrations(rows)
    logger.info(f"The number of rows initially processed is {len(integration_results)}")

    interval_integrations = []
    current_time = datetime.now()

    active_channel_ids = set()

    existing_entries = redis_client.zrange('integration_schedule', 0, -1)

    existing_entries_map = {}
    for entry in existing_entries:
        entry_data = json.loads(entry)
        existing_entries_map[entry_data.get('channel_id')] = entry

    def process_integration(index, integration_result):
        integration, json_content = integration_result

        if json_content and json_content.get("data", {}).get("integration_type") == "interval":
            channel_id = integration.channel_id
            active_channel_ids.add(channel_id)
            settings = json.loads(integration.setting_entry).get("settings", [])
            
            interval = next(
                (item.get("default") for item in settings if item.get("label") == "interval"),
                None
            )

            if interval:
                try:
                    next_execution = next(CronSim(interval, current_time))
                except Exception as e:
                    logger.error(f"The cron schedule {interval} is invalid: {e}")
                    return index, False
                
                integration_data = {
                    "channel_id": integration.channel_id,
                    "target_url": json_content.get("data", {}).get("target_url"),
                    "tick_url": json_content.get("data", {}).get("tick_url"),
                    "interval": interval,
                    "next_execution": next_execution.isoformat() if next_execution else None,
                    "settings": settings
                }
                
                interval_integrations.append(integration_data)
                
                
                if next_execution:
                    redis_client.zadd(
                        'integration_schedule',
                        {json.dumps(integration_data): next_execution.timestamp()}
                    )

                return index, str(next_execution.timestamp())
        return index, True


    with ThreadPoolExecutor(max_workers=100) as executor:
        futures = {executor.submit(process_integration, i, integration_results[i]): i for i in range(len(integration_results))}

        wait(futures)

        # Clean up deactivated integrations
        for chan_id in existing_entries_map.keys():
            if chan_id not in active_channel_ids:
                redis_client.zrem('integration_schedule', existing_entries_map[chan_id])


    logger.info(f"The number of intervals that were processed is: {len(interval_integrations)}")
    
    return "Completed the execution of the execute integration function"


@app.task(name='telex_queue_processor.execute_interval_integrations')
@safe_execution
def execute_interval_integrations():
    logger.info("yoooo, this shit ain't working")
    current_time = datetime.now().timestamp()
    
    # Get all integrations that need to be executed up to current time
    due_integrations = redis_client.zrangebyscore(
        'integration_schedule',
        '-inf',  # Start from beginning
        current_time  # Up to current time
    )

    logger.info(f"running {len(due_integrations)} integrations right now")
    

    def process_integration(index, integration_json):
        integration_data = json.loads(integration_json)
        tick_url = integration_data.get('tick_url')

        if tick_url:
            logger.info(f"Executing integration with tick_url: {tick_url}")
            try:
                http.post(
                    tick_url, 
                    headers={"Content-Type": "application/json"},
                    json={
                        "channel_id": integration_data["channel_id"],
                        "return_url": get_return_url(app_env, integration_data["channel_id"]), 
                        "settings": integration_data["settings"]
                    }
                )
            except Exception as e:
                logger.error(f"Skipping integration with tick url {tick_url} due to exception {e}")

            # Calculate and update next execution time
            interval = integration_data.get('interval')
            if interval:
                current_dt = datetime.now()
                next_execution = next(CronSim(interval, current_dt), None)

                if next_execution:
                    integration_data['next_execution'] = next_execution.isoformat()
                    
                    redis_client.zrem('integration_schedule', integration_json)
                    # Refetch is already doing this for us, for now
                    #
                    # redis_client.zadd(
                    #     'integration_schedule',
                    #     {json.dumps(integration_data): next_execution.timestamp()}
                    # )

        return index, True

    with ThreadPoolExecutor(max_workers=100) as executor:  
        futures = {executor.submit(process_integration, i, due_integrations[i]): i for i in range(len(due_integrations))}

        wait(futures)
        return "Completed the execution of the execute integration function"

@app.task(name='telex_queue_processor.handle_new_message', max_retries=1, default_retry_delay=1)
@safe_execution
def new_message_task(data):
    if not isinstance(data, dict):
        logger.error(f"Invalid data type received: {type(data)}")
        return "Invalid data format, exiting early"

    channel_id = data.get('channel_id')
    webhook_slug     = data.get('webhook_slug')
    message_content = data.get('message_content', {})
    return_url = data.get('return_url')

    if not channel_id:
        return "No channel id supplied, exiting early"

    query = None

    if webhook_slug:
        query = fetch_integration_by_webhook_slug
    else:
        query = fetch_integration_by_channel_id
    
    integrations = []
    try:
        integrations = fetch_rows(query=query, model_class=Integration, params=(channel_id,))
    except Exception as e:
        logger.error(f"Database query failed: {e}")
        return "Database error, exiting early"

    modifier_integrations = []
    interval_integrations = []
    output_integrations = []

    for integration in integrations:
        json_url = integration.json_url
        if not json_url:
            logger.error(f"No json_url found for integration with channel_id {channel_id}")
            continue

        json_content_response = None
        try:
            json_content_response = http.get(json_url)
        except Exception as e:
            logger.info(f"Cannot fetch {json_url}: {e}")
            continue

        if json_content_response.ok:
            logger.info("Modifier JSON content response is ok")
            json_content_obj = json_content_response.json()

            integration_type = json_content_obj.get("data").get("integration_type")
            target_url = json_content_obj.get("data").get("target_url", "")
            settings = (json.loads(integration.setting_entry)).get("settings", [])

            if integration_type == "modifier":
                modifier_integrations.append({
                    "target_url": target_url,
                    "settings": settings
                })
            if integration_type == "interval" and target_url:
                interval_integrations.append({
                    "channel_id": channel_id,
                    "target_url": target_url,
                    "settings": settings  
                })
            elif integration_type == "output":
                output_integrations.append({
                    "target_url": target_url,
                    "settings": settings
                })
 
    logger.info(f"the modifier integrations are {modifier_integrations}")

    for integration in modifier_integrations:
        target_url = integration["target_url"]
        if not target_url:
            continue

        request_object = {
            "message": message_content.get("message", ""),
            "settings": integration["settings"]
        }

        try:
            response = http.post(target_url, json=request_object, headers={"Content-Type": "application/json"})
            
            if response.status_code != 200:
                logger.error(f"Failed to send message to {target_url} (Status: {response.status_code}): {response.text}")
                continue

            try:
                response_json = response.json()
                message_content["message"] = response_json.get("message", message_content.get("message", ""))
            except ValueError:
                logger.error(f"Failed to parse JSON response from {target_url}: {response.text}")
                continue  # Move to next integration

        except http.RequestException as e:
            logger.error(f"Request failed for {target_url}: {e}")
            continue  # Move to next integration

    message_content["channel_id"] = channel_id

    logger.info(f"Sending to telex channel {channel_id} with return url {return_url} and message content {json.dumps(message_content)}")

    send_to_telex_channel(return_url, message_content)
    send_to_interval_integrations(message_content, interval_integrations)
    send_to_output_integrations(message_content, output_integrations)

    return "Finished processing new message task"

@app.task(name='telex_queue_processor.handle_processed_intervals_message')
@safe_execution
def handle_processed_intervals_message(data):
    channel_id = data.get('channel_id')
    return_url = data.get('return_url')
    standard_msg_obj = TelexStandardFormatModel(**data.get('message_content', {}))

    # Send to the Telex channel
    standard_msg_obj.channel_id = channel_id     
    channel_response = http.post(return_url, json=standard_msg_obj.model_dump())

    # Proceed to send to output integrations
    integrations = fetch_rows(query=fetch_integration_by_channel_id, model_class=Integration, params=(channel_id,))

    def send_to_output(integration: Integration):
        try:
            integration = complete_integration_fetch(integration)
            if integration.type == "output":
                payload = {
                    "message": standard_msg_obj.message,
                    "settings": json.loads(integration.setting_entry).get("settings", None)
                }

                http.post(integration.target_url, json=payload)
        except Exception as e:
            logger.error(f"Failed to send to output integration - json url {integration.json_url}: ERR_CODE {e.__class__.__name__}")
    
    with ThreadPoolExecutor(max_workers=10) as executor:
        futures = {executor.submit(send_to_output, integration): integration for integration in integrations}
        wait(futures)

    if channel_response.ok:
        return "Successfully sent interval processed message to Telex!"
    else:
        logger.error(f"Error in sending interval processed message to Telex: {channel_response.text}")
        return "Error in sending interval processed message to Telex"
   