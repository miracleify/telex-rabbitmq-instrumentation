import re
import json
from typing import Optional
from cronsim import CronSim
from uuid import uuid4
from bs4 import BeautifulSoup
import requests
from telex_queue_processor.services.custom_requests import http
from celery import Celery
from datetime import datetime, timedelta
from dotenv import load_dotenv
from concurrent.futures import ThreadPoolExecutor, wait
from telex_queue_processor.config.decorators import safe_execution
from telex_queue_processor.config.utils import get_return_url
from telex_queue_processor.core.database import fetch_rows, fetch_single_row
from telex_queue_processor.config.logger import logger
import telex_queue_processor.core.helpers as helpers
from typing import Optional

import telex_queue_processor.models.a2a as a2a
from telex_queue_processor.models.integrations import (
    Integration,
    TelexStandardFormatModel,
)
from telex_queue_processor.services.env import validate_environment
import telex_queue_processor.services.parallel_processing as parallel_processing
from telex_queue_processor.services.sequential_processing import (
    modify_message_in_chain,
    group_integrations_by_type,
)
from telex_queue_processor.services.redis import (
    get_redis_client,
    redis_keys,
    DMTask,
    DMMeta,
)
import telex_queue_processor.queries.integrations as queries
from uuid import uuid4

load_dotenv()
env_vars = validate_environment()

broker_url = env_vars["CELERY_BROKER_URL"]
backend_url = env_vars["CELERY_BACKEND_URL"]
main_queue = env_vars["MAIN_QUEUE"]
app_env = env_vars["APP_ENV"]

app = Celery("telex_queue_processor", broker=broker_url)

redis_client = get_redis_client()

app.conf.timezone = "Africa/Lagos"
app.conf.task_ignore_result = True
app.conf.task_default_queue = main_queue

app.conf.beat_schedule = {
    # "refetch-interval-integrations": {
    #     "task": "telex_queue_processor.refetch_integrations",
    #     "schedule": timedelta(minutes=1),
    # },
    # "execute-interval-integrations": {
    #     "task": "telex_queue_processor.execute_interval_integrations",
    #     "schedule": timedelta(minutes=1),
    # },
    "poll-pending-tasks": {
        "task": "telex_queue_processor.poll_pending_tasks",
        "schedule": timedelta(seconds=5),
    }
}


@app.task(name="telex_queue_processor.refetch_integrations")
@safe_execution
def refetch_integrations(limit: Optional[int] = None):
    rows = []
    if limit:
        rows = fetch_rows(
            query=queries.fetch_interval_integrations_with_limit,
            params=(limit,),
            model_class=Integration,
        )
    else:
        rows = fetch_rows(
            query=queries.fetch_interval_integrations, model_class=Integration
        )

    integration_results = parallel_processing.complete_integration_fetch_in_parallel(
        rows
    )

    interval_integrations = []
    current_time = datetime.now()

    active_channel_ids = set()

    existing_entries = redis_client.zrange(redis_keys.integration_schedule, 0, -1)

    existing_entries_map = {}
    for entry in existing_entries:
        entry_data = json.loads(entry)
        existing_entries_map[entry_data.get("channel_id")] = entry

    def process_integration(index: int, integration: Integration):
        channel_id = integration.channel_id
        settings = integration.settings

        active_channel_ids.add(channel_id)

        interval = next(
            (
                item.get("default")
                for item in settings
                if item.get("label") == "interval"
            ),
            None,
        )

        if interval:
            try:
                next_execution = next(CronSim(interval, current_time))
            except Exception as e:
                logger.error(f"The cron schedule {interval} is invalid: {e}")
                return index, False

            integration_data = {
                "channel_id": integration.channel_id,
                "target_url": integration.target_url,
                "tick_url": integration.tick_url,
                "interval": interval,
                "next_execution": (
                    next_execution.isoformat() if next_execution else None
                ),
                "settings": settings,
            }

            interval_integrations.append(integration_data)

            if next_execution:
                redis_client.zadd(
                    redis_keys.integration_schedule,
                    {json.dumps(integration_data): next_execution.timestamp()},
                )

            return index, str(next_execution.timestamp())
        return index, True

    with ThreadPoolExecutor(max_workers=100) as executor:
        futures = {
            executor.submit(process_integration, i, integration_results[i]): i
            for i in range(len(integration_results))
        }

        wait(futures)

        # Clean up deactivated integrations
        for chan_id in existing_entries_map.keys():
            if chan_id not in active_channel_ids:
                redis_client.zrem(
                    redis_keys.integration_schedule, existing_entries_map[chan_id]
                )

    logger.info(
        f"The number of intervals that were processed is: {len(interval_integrations)}"
    )

    return "Completed the execution of the refetch integration function"


@app.task(name="telex_queue_processor.execute_interval_integrations")
@safe_execution
def execute_interval_integrations():
    current_time = datetime.now().timestamp()

    # Get all integrations that need to be executed up to current time
    due_integrations = redis_client.zrangebyscore(
        redis_keys.integration_schedule,
        "-inf",  # Start from beginning
        current_time,  # Up to current time
    )

    logger.info(f"running {len(due_integrations)} integrations right now")

    def process_integration(index, integration_json):
        integration_data = json.loads(integration_json)
        tick_url = integration_data.get("tick_url")

        if tick_url:
            logger.info(f"Executing integration with tick_url: {tick_url}")
            try:
                http.post(
                    tick_url,
                    headers={"Content-Type": "application/json"},
                    json={
                        "channel_id": integration_data["channel_id"],
                        "return_url": get_return_url(
                            app_env, integration_data["channel_id"]
                        ),
                        "settings": integration_data["settings"],
                    },
                )
            except Exception as e:
                logger.error(
                    f"Skipping integration with tick url {tick_url} due to exception {e}"
                )

            # Calculate and update next execution time
            interval = integration_data.get("interval")
            if interval:
                current_dt = datetime.now()
                next_execution = next(CronSim(interval, current_dt), None)

                if next_execution:
                    integration_data["next_execution"] = next_execution.isoformat()

                    redis_client.zrem(redis_keys.integration_schedule, integration_json)
                    # Refetch is already doing this for us, for now
                    #
                    # redis_client.zadd(
                    #     'integration_schedule',
                    #     {json.dumps(integration_data): next_execution.timestamp()}
                    # )

        return index, True

    with ThreadPoolExecutor(max_workers=100) as executor:
        futures = {
            executor.submit(process_integration, i, due_integrations[i]): i
            for i in range(len(due_integrations))
        }

        wait(futures)
        return "Completed the execution of the execute integration function"


@safe_execution
def handle_chess_move(text, agents, channel_id, standard_msg, return_url):
    chess_move = re.search(r"ca:\s*([a-zA-Z0-9=+#-]+)", text)

    move = chess_move.group(1).strip()

    rpc_request = a2a.SendMessageRequest(
        params=a2a.MessageSendParams(
            id=channel_id,
            sessionId=channel_id,
            message=a2a.Message(role="user", parts=[a2a.TextPart(text=move)]),
        )
    )

    res = http.post(agents["ca"], json=rpc_request.model_dump())
    jsonrpcresult = json.loads(res.text).get("result")
    res_obj = a2a.SendMessageResponse(result=jsonrpcresult)

    message_parts = res_obj.result.status.message.parts
    for part in message_parts:
        if part.kind == "text":
            standard_msg.message += part.text
        elif part.kind == "file":
            standard_msg.media = [
                {
                    "id": part.file.name,
                    "file_name": part.file.name,
                    "file_type": part.file.mimeType,
                    "mime_type": part.file.mimeType,
                    "file_link": part.file.uri,
                }
            ]

    helpers.send_to_telex_channel(return_url, standard_msg)


@safe_execution
def handle_debug_agent(text, agents, channel_id, standard_msg, return_url):
    agent_url = agents["debug_agent"]

    rpc_request = a2a.SendMessageRequest(
        params=a2a.MessageSendParams(
            id=channel_id,
            sessionId=channel_id,
            message=a2a.Message(role="user", parts=[a2a.TextPart(text=text)]),
        )
    )

    rq_obj = rpc_request.model_dump()
    model_json_string = json.dumps(rq_obj, indent=8)

    standard_msg.message = f"""
    Sending the following request to the debug agent
    {model_json_string}
    """
    helpers.send_to_telex_channel(return_url, standard_msg)

    res = http.post(agent_url, json=rpc_request.model_dump())

    standard_msg.message = f"""
    The debug agent responded with the following
    {json.dumps(json.loads(res.text), indent=8)}
    """
    helpers.send_to_telex_channel(return_url, standard_msg)


@app.task(name="telex_queue_processor.handle_new_message")
@safe_execution
def new_message_task(data):
    """
    This function supports both webhook and user channel messages
    For agent sending messages to DMs, check handle_direct_message
    For agent sending messages to channels, check handle_processed_intervals_message
    """
    if not isinstance(data, dict):
        logger.error(f"Invalid data type received: {type(data)}")
        return "Invalid data format, exiting early"

    channel_id = helpers.extract_channel_id(
        data.get("channel_id"), data.get("webhook_slug")
    )
    if not channel_id:
        return "No channel id or webhook slug supplied, exiting early"

    message_content = data.get("message_content", {})
    standard_msg = TelexStandardFormatModel(**message_content)
    standard_msg.channel_id = channel_id
    return_url = data.get("return_url")

    agents = {
        "ca": "https://system-integration.telex.im/chessagent",
        "debug_agent": "https://system-integration.telex.im/agents/debug_agent",
        "langgraph": "https://system-integration.telex.im/agents/langgraph",
        "mindsdb": "https://system-integration.telex.im/agents/mindsdb",
        "marvin": "https://system-integration.telex.im/agents/marvin",
    }

    soup = BeautifulSoup(standard_msg.message, "html.parser")
    text = soup.get_text()

    if not (standard_msg.user_id):
        # webhook message, do an extra query for the org_id
        # channel_id <-> org_id mapping
        org_id = redis_client.hget(redis_keys.channel_id_org_id_mapping, channel_id)

        if not (org_id):
            org_channel = fetch_single_row(
                query=queries.fetch_organisation_id_by_channel_id,
                model_class=None,
                params=(channel_id,),
            )
            org_id = org_channel.get("organisation_id", "")
            redis_client.hset(redis_keys.channel_id_org_id_mapping, channel_id, org_id)

        standard_msg.org_id = org_id

    integrations = fetch_rows(
        query=queries.fetch_integration_by_org_and_channel_id,
        model_class=Integration,
        params=(standard_msg.org_id, channel_id),
    )

    modifier_integrations, interval_integrations, output_integrations = (
        group_integrations_by_type(integrations)
    )

    standard_msg = modify_message_in_chain(standard_msg, modifier_integrations)
    helpers.send_to_telex_channel(return_url, standard_msg)
    parallel_processing.send_to_integrations(
        standard_msg, interval_integrations + output_integrations
    )

    return "Finished processing new message task"


@app.task(name="telex_queue_processor.poll_pending_tasks")
@safe_execution
def poll_pending_tasks():
    # Fetch all tasks in the queue
    task_entries = redis_client.zrange(redis_keys.task_list, 0, -1)

    for entry_json in task_entries:
        try:
            task = DMTask.model_validate_json(entry_json)
        except Exception as e:
            logger.error(f"Invalid task JSON in task_list: {e}")
            redis_client.zrem(redis_keys.task_list, entry_json)
            continue

        # Lookup metadata for session
        meta_key = redis_keys.channel_meta_prefix + task.channel_id
        task_id = task.task_id  # fallback
        return_url = task.return_url
        channel_id = task.channel_id
        org_id = task.org_id
        agent = task.agent

        rpc_request = a2a.GetMessageRequest(
            id=uuid4().hex,
            params=a2a.TaskQueryParams(id=task_id, taskId=task_id, historyLength=0),
        )

        try:
            response = http.post(agent.base_url, json=rpc_request.model_dump())
            a2a_response = a2a.GetTaskResponse(**response.json())

        except Exception as e:
            logger.error(f"Failed polling task {task.task_id}: {e}")
            continue

        if a2a_response.error:
            logger.error(
                f"A2A error on task {task.task_id}: {a2a_response.error.message}"
            )

            if a2a_response.error.code == a2a.TaskNotFoundError().code:
                redis_client.zrem(redis_keys.task_list, entry_json)
            continue

        updated_task = a2a_response.result
        if not updated_task:
            logger.warning(f"Task {task.task_id} returned no result")
            continue

        task_state = updated_task.status.state

        # === Message Formatting ===
        standard_msg = TelexStandardFormatModel(
            message="", channel_id=channel_id, org_id=org_id, is_dm=True, media=[]
        )

        if updated_task.status.message:
            for part in updated_task.status.message.parts:
                if part.kind == "text":
                    standard_msg.message += part.text
                elif part.kind == "file":
                    standard_msg.media.append(
                        {
                            "id": part.file.name,
                            "file_name": part.file.name,
                            "file_type": part.file.mimeType,
                            "mime_type": part.file.mimeType,
                            "file_link": part.file.uri,
                        }
                    )

        standard_msg.state = task_state

        # === Remove or Re-score Task ===
        tasks_key = redis_keys.channel_tasks_prefix + channel_id

        if task_state in a2a.terminal_task_state:
            redis_client.zrem(redis_keys.task_list, entry_json)

        """
        elif task_state == a2a.TaskState.input_required or task_state == a2a.TaskState.auth_required:
            redis_client.lpop(tasks_key)
            redis_client.zrem(redis_keys.task_list, entry_json)
            standard_msg.state = task_state
        else:
            # Re-score to retry later (optional: backoff logic could go here)
            now_score = datetime.utcnow().timestamp()
            redis_client.zadd(redis_keys.task_list, {entry_json: now_score})

        # === Redis Update + Response Send ===
        """
        updated_dm_task = DMTask(
            task_id=updated_task.id,
            state=task_state,
            agent=agent,
            return_url=return_url,
            channel_id=channel_id,
            org_id=org_id,
        )
        redis_client.lpop(tasks_key)
        redis_client.lpush(tasks_key, updated_dm_task.model_dump_json())

        if return_url:
            helpers.send_to_dm_channel(return_url, standard_msg)

    return "Finished polling pending tasks"


def handle_send_message_success_response(
    a2a_response: a2a.SendMessageResponse,
    standard_msg: TelexStandardFormatModel,
    latest_task: DMTask,
    tasks_key: str,
    debug_mode: bool,
    agent: Integration,
    return_url: str,
    channel_id: str,
    org_id: str,
):
    result = a2a_response.result
    if isinstance(result, a2a.Task):
        task_state = result.status.state
        task_id = result.id

        standard_msg.state = task_state

        if debug_mode:
            standard_msg.message += (
                f"<div><i>Current task state: {task_state}</i></div>"
            )

        if task_state not in a2a.terminal_task_state:
            print(f"Task is in {task_state} state")
            task_entry = DMTask(
                task_id=task_id,
                state=task_state,
                agent=agent,
                return_url=return_url,
                channel_id=channel_id,
                org_id=org_id,
            ).model_dump_json()

            score = datetime.utcnow().timestamp()
            redis_client.zadd(redis_keys.task_list, {task_entry: score})

        if result.status.message:
            standard_msg.media = []
            for part in result.status.message.parts:
                if part.kind == "text":
                    standard_msg.message += part.text
                elif part.kind == "file":
                    standard_msg.media.append(
                        {
                            "id": part.file.name,
                            "file_name": part.file.name,
                            "file_type": part.file.mimeType,
                            "mime_type": part.file.mimeType,
                            "file_link": part.file.uri,
                        }
                    )

        task = DMTask(
            task_id=task_id,
            state=task_state,
            agent=agent,
            return_url=return_url,
            channel_id=channel_id,
            org_id=org_id,
        )
        redis_client.lpush(tasks_key, task.model_dump_json())

    elif isinstance(result, a2a.Message):
        standard_msg.media = []
        message_parts = result.parts
        for part in message_parts:
            if part.kind == "text":
                standard_msg.message += part.text
            elif part.kind == "file":
                standard_msg.media = [
                    {
                        "id": part.file.name,
                        "file_name": part.file.name,
                        "file_type": part.file.mimeType,
                        "mime_type": part.file.mimeType,
                        "file_link": part.file.uri,
                    }
                ]

        if latest_task is not None:
            redis_client.lpush(tasks_key, latest_task.model_dump_json())


def handle_send_message_error_response(
    a2a_response: a2a.SendMessageResponse,
    standard_msg: TelexStandardFormatModel,
    latest_task: DMTask,
    tasks_key: str,
):
    standard_msg.message += f"<p style='color:red'>{a2a_response.error.message}</p>"
    if isinstance(a2a_response.error.data, str):
        standard_msg.message += f"<p style='color:red'>{a2a_response.error.data}</p>"

    if latest_task is not None:
        redis_client.lpush(tasks_key, latest_task.model_dump_json())


@app.task(name="telex_queue_processor.handle_direct_message")
@safe_execution
def handle_direct_message(data):
    channel_id = data.get("channel_id")
    return_url = data.get("return_url")
    agent_id = data.get("agent_id")
    org_id = data.get("org_id")

    standard_msg = TelexStandardFormatModel(**data.get("message_content", {}))
    standard_msg.is_dm = True

    redis_client.sadd(redis_keys.direct_message_channels, channel_id)
    query = (
        queries.fetch_agent_details_by_agent_and_org_id
        if org_id
        else queries.fetch_agent_details
    )
    params = (agent_id, org_id) if org_id else (agent_id,)

    tasks_key = redis_keys.channel_tasks_prefix + channel_id
    dm_meta_key = redis_keys.channel_meta_prefix + channel_id
    task_id = None
    debug_mode = 0

    latest_task = None

    if redis_client.exists(tasks_key):
        task_id, latest_task, should_return_early, early_return_message = (
            helpers.process_existing_tasks(tasks_key, return_url, standard_msg)
        )
        if should_return_early:
            return early_return_message

    if redis_client.exists(dm_meta_key):
        debug_mode = int(redis_client.hget(dm_meta_key, redis_keys.debug_mode))

    agent_details = fetch_single_row(
        query=query,
        model_class=Integration,
        params=params,
    )

    if not (agent_details):
        return f"No agent found against the given agent_id - {agent_id}"

    agent = helpers.complete_integration_fetch(integration=agent_details)

    soup = BeautifulSoup(standard_msg.message, "html.parser")
    message_text = soup.get_text()
    standard_msg.message = ""

    if message_text.strip().lower().startswith("!debug"):
        debug_command_parts = message_text.strip().split(maxsplit=1)
        has_extra_text = len(debug_command_parts) > 1

        new_debug_mode = int(not debug_mode)
        debug_status_text = "on" if new_debug_mode else "off"

        redis_client.hset(dm_meta_key, redis_keys.debug_mode, new_debug_mode)

        standard_msg.message = (
            f"""<p style="color:blue">Debug mode {debug_status_text}</p>"""
        )
        if not has_extra_text:
            if latest_task is not None:
                redis_client.lpush(tasks_key, latest_task.model_dump_json())

            helpers.send_to_dm_channel(return_url, standard_msg)

            return f"Turned {debug_status_text} debug mode"
        else:
            message_text = debug_command_parts[1]

    message = a2a.Message(
        role="user",
        parts=[a2a.TextPart(text=message_text)],
        messageId=uuid4().hex,
        contextId=channel_id,
        taskId=task_id,
    )

    rpc_request = a2a.SendMessageRequest(
        method="message/send",
        id=uuid4().hex,
        params=a2a.MessageSendParams(message=message),
    )

    if agent.capabilities and agent.capabilities.pushNotifications:
        environment = "ping.staging" if app_env == "staging" else "ping"
        url = f"https://{environment}.telex.im/v1/a2a/return/{channel_id}"

        api_key_obj = fetch_single_row(
            query=queries.fetch_api_key, model_class=None, params=(channel_id,)
        )
        api_key = api_key_obj.get("telex_api_key")

        configuration = a2a.MessageSendConfiguration(
            acceptedOutputModes=["text/plain", "image/png", "image/jpg"],
            historyLength=1,
            pushNotificationConfig=a2a.PushNotificationConfig(
                url=url,
                authentication=a2a.PushNotificationAuthenticationInfo(
                    credentials=api_key, schemes=["TelexApiKey"]
                ),
            ),
            blocking=False,
        )

        rpc_request.params.configuration = configuration

        rq_obj = rpc_request.model_dump()
        res = requests.post(agent.base_url, json=rq_obj)

        a2a_response = a2a.SendMessageResponse.model_validate_json(res.text)

        print(a2a_response)

        if hasattr(a2a_response, "result") and a2a_response.result:
            handle_send_message_success_response(
                a2a_response,
                standard_msg,
                latest_task,
                tasks_key,
                debug_mode,
                agent,
                return_url,
                channel_id,
                org_id,
            )

        if hasattr(a2a_response, "error") and a2a_response.error:
            handle_send_message_error_response(
                a2a_response, standard_msg, latest_task, tasks_key
            )

        return "Finished sending message, expecting push notification response"

    rq_obj = rpc_request.model_dump()

    helpers.agent_log_entry(channel_id, "REQUEST", rpc_request.model_dump())

    res = requests.post(agent.base_url, json=rq_obj)

    try:
        response_data = res.json()
    except ValueError:
        response_data = res.text

    helpers.agent_log_entry(channel_id, "RESPONSE", response_data)

    a2a_response = a2a.SendMessageResponse.model_validate_json(res.text)
    task_state = a2a.TaskState.unknown

    if hasattr(a2a_response, "result") and a2a_response.result:
        handle_send_message_success_response(
            a2a_response,
            standard_msg,
            latest_task,
            tasks_key,
            debug_mode,
            agent,
            return_url,
            channel_id,
            org_id,
        )

    if hasattr(a2a_response, "error") and a2a_response.error:
        handle_send_message_error_response(
            a2a_response, standard_msg, latest_task, tasks_key
        )

    helpers.send_to_dm_channel(return_url, standard_msg)

    return "Finished direct message processing"


# TODO: Add handling to ensure that agents are actually bots before sending message
@app.task(name="telex_queue_processor.handle_processed_intervals_message")
@safe_execution
def handle_processed_intervals_message(data):
    channel_id = helpers.extract_channel_id(
        data.get("channel_id"), data.get("webhook_slug")
    )
    return_url = data.get("return_url")
    api_key = data.get("api_key")
    is_dm_channel = redis_client.sismember(
        redis_keys.direct_message_channels, channel_id
    )

    agent_details = helpers.get_agent_details_from_api_key(api_key)
    org_id = agent_details.org_id

    if is_dm_channel:
        standard_msg = TelexStandardFormatModel(
            message="", channel_id=channel_id, org_id=org_id, is_dm=True, media=[]
        )

        a2a_response = a2a.SendMessageResponse(**data.get("message_content", {}))

        tasks_key = redis_keys.channel_tasks_prefix + channel_id
        dm_meta_key = redis_keys.channel_meta_prefix + channel_id
        task_id = None
        debug_mode = 0

        latest_task = None

        agent = helpers.complete_integration_fetch(integration=agent_details)

        if redis_client.exists(dm_meta_key):
            debug_mode = int(redis_client.hget(dm_meta_key, redis_keys.debug_mode))

        if hasattr(a2a_response, "result") and a2a_response.result:
            handle_send_message_success_response(
                a2a_response,
                standard_msg,
                latest_task,
                tasks_key,
                debug_mode,
                agent,
                return_url,
                channel_id,
                org_id,
            )

        if hasattr(a2a_response, "error") and a2a_response.error:
            handle_send_message_error_response(
                a2a_response, standard_msg, latest_task, tasks_key
            )

        if redis_client.exists(tasks_key):
            task_id, latest_task, should_return_early, early_return_message = (
                helpers.process_existing_tasks(tasks_key, return_url, standard_msg)
            )
            if should_return_early:
                return early_return_message

        helpers.send_to_dm_channel(return_url, standard_msg)
        return "Sent return message to DM conversation"

    standard_msg = TelexStandardFormatModel(**data.get("message_content", {}))
    standard_msg.channel_id = channel_id

    organisation_id = helpers.get_organisation_id_from_channel_id(channel_id)
    if not (organisation_id):
        return "No organisation id found against the given channel id, exiting..."

    integrations = fetch_rows(
        query=queries.fetch_integration_by_org_and_channel_id,
        model_class=Integration,
        params=(organisation_id, channel_id),
    )

    modifier_integrations, interval_integrations, output_integrations = (
        group_integrations_by_type(integrations)
    )

    agents_without_originator = (
        list(
            filter(
                lambda x: x.id != agent_details.id,
                (interval_integrations + output_integrations),
            )
        )
        if agent_details
        else []
    )

    standard_msg = modify_message_in_chain(standard_msg, modifier_integrations)
    helpers.send_to_telex_channel(return_url, standard_msg, agent_details)
    parallel_processing.send_to_integrations(standard_msg, agents_without_originator)

    return "Sent return message to telex channel and integrations"
