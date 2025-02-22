import json
import time
from pydantic import ValidationError
from cronsim import CronSim
from telex_queue_processor.services.custom_requests import http
from celery import Celery
from datetime import datetime, timedelta
from dotenv import load_dotenv
from concurrent.futures import ThreadPoolExecutor
from telex_queue_processor.config.decorators import safe_execution
from telex_queue_processor.config.utils import get_return_url
from telex_queue_processor.core.database import fetch_rows
from telex_queue_processor.config.logger import logger
from telex_queue_processor.core.helpers import send_to_telex_channel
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
    try:
        logger.info("Entering the refetch interval integrations function")
        query = fetch_interval_integrations

        rows, row_count  = fetch_rows(query=query, model_class=Integration, return_count=True)
        logger.info(f"The number of rows fetched is {len(rows)}")
        redis_client.set(f"query_count:{int(time.time())}", row_count, ex=86400) 
        integration_results = process_filter_integrations(rows)
        redis_client.set(f"integration_result_count:{int(time.time())}", len(integration_results), ex=86400) 

        interval_integrations = []
        current_time = datetime.now()

        active_channel_ids = set()

        logger.info("the refetch integration function")

        try:
            existing_entries = redis_client.zrange('integration_schedule', 0, -1)

            existing_entries_map = {}
            for entry in existing_entries:
                entry_data = json.loads(entry)
                existing_entries_map[entry_data.get('channel_id')] = entry

            for integration, json_content in integration_results:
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
                            logger.error(f"The cron schedule {interval} is invalid")
                            continue

                        
                        integration_data = {
                            "channel_id": integration.channel_id,
                            "target_url": json_content.get("data", {}).get("target_url"),
                            "tick_url": json_content.get("data", {}).get("tick_url"),
                            "interval": interval,
                            "next_execution": next_execution.isoformat() if next_execution else None,
                            "settings": settings
                        }
                        
                        interval_integrations.append(integration_data)
                        
                        # Remove existing entry if it exists
                        existing_entry = existing_entries_map.get(channel_id)
                        if existing_entry:
                            redis_client.zrem('integration_schedule', existing_entry)
                        
                        # Store individual integration data with next_execution as score
                        if next_execution:
                            logger.info(f"Adding to redis {json.dumps(integration_data)}")
                            redis_client.zadd(
                                'integration_schedule',
                                {json.dumps(integration_data): next_execution.timestamp()}
                            )
        except Exception as e:
            logger.error(f"The interval for loop fails at {e}")

        # Clean up deactivated integrations
        existing_entries = redis_client.zrange('integration_schedule', 0, -1)
        for entry in existing_entries:
            entry_data = json.loads(entry)
            if entry_data.get('channel_id') not in active_channel_ids:
                redis_client.zrem('integration_schedule', entry)

        redis_client.set('interval_integrations', json.dumps(interval_integrations))

    except Exception as e:
        logger.error(e)


@app.task(name='telex_queue_processor.execute_interval_integrations')
@safe_execution
def execute_interval_integrations():
    try:
        logger.info("yoooo, this shit ain't working")
        current_time = datetime.now().timestamp()
        
        # Get all integrations that need to be executed up to current time
        due_integrations = redis_client.zrangebyscore(
            'integration_schedule',
            '-inf',  # Start from beginning
            current_time  # Up to current time
        )

        logger.info(f"running {len(due_integrations)} integrations right now")
        with open("something.txt", "a+") as file:
            file.write("before run")
            file.write("\n".join(due_integrations) + "\n"*20)

        def process_integration(integration_json):
            logger.info(f"The integration json is {integration_json}")
            integration_data = json.loads(integration_json)
            tick_url = integration_data.get('tick_url')

            logger.info(f"The tick url is {tick_url}")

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
                    next_execution = next(CronSim(interval, current_dt))
                    integration_data['next_execution'] = next_execution.isoformat()

                    # Update the schedule
                    redis_client.zadd(
                        'integration_schedule',
                        {json.dumps(integration_data): next_execution.timestamp()}
                    )
            
            # Remove the current execution time from the sorted set
            redis_client.zrem('integration_schedule', integration_json)

        with open("something.txt", "a+") as file:
            file.write("after run")
            file.write("\n".join(due_integrations) + "\n"*20)

        with ThreadPoolExecutor(max_workers=100) as executor:  
            executor.map(process_integration, due_integrations)

    except Exception as e:
        logger.error(f"Error in execute_interval_integrations: {e}")
        raise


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

@app.task(
    name='telex_queue_processor.handle_processed_intervals_message', 
    max_retries=1, 
    default_retry_delay=1,
)
@safe_execution
def handle_processed_intervals_message(data):
    channel_id = data.get('channel_id')
    return_url = data.get('return_url')
    message_content = data.get('message_content', {})

    try:
        TelexStandardFormatModel(**message_content)
    except ValidationError as e:
        logger.error(f"Error validating the processed interval message {e.errors()}")
        return "Error validating the processed interval messag"
    

    message_content["channel_id"] = channel_id

    headers = {"Content-Type": "application/json"}
    res = http.post(return_url, headers=headers, json=message_content)

    if res.ok:
        return "Successfully sent interval processed message to Telex!"
    else:
        logger.error(res.text)
        return "Error in sending interval processed message to Telex"