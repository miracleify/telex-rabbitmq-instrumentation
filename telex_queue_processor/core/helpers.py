import os
import json
from enum import Enum
import datetime
from typing import Optional, Tuple
from telex_queue_processor.models.integrations import (
    Integration,
    AuthSettings,
    TelexStandardFormatModel,
    MessageType,
    BotProfile,
    DMTask,
    blocking_task_state,
    paused_task_state,
)
from dotenv import load_dotenv
from telex_queue_processor.core.cryptography.chachapoly import decrypt_api_key
from telex_queue_processor.queries.integrations import (
    fetch_org_id_by_dm_channel_id,
    fetch_agent_details_by_agent_and_org_id,
    fetch_organisation_id_by_channel_id,
)
import telex_queue_processor.models.a2a as a2a
from telex_queue_processor.core.database import fetch_single_row
from telex_queue_processor.queries.integrations import fetch_channel_id_by_webhook_slug
from telex_queue_processor.services.custom_requests import http
from telex_queue_processor.config.logger import logger
from telex_queue_processor.services.redis import get_redis_client, redis_keys
from telex_queue_processor.services.env import validate_environment
from cachetools import TTLCache
from redis import Redis

load_dotenv()
env_vars = validate_environment()
telex_encryption_key = env_vars["TELEX_ENCRYPTION_KEY"]

redis_client = get_redis_client()
cache = TTLCache(maxsize=10_000, ttl=60 * 5)  # 5 minutes


def complete_integration_fetch(integration: Integration) -> Integration:
    try:
        res_json = None
        json_url = integration.json_url

        if json_url in cache:
            res_json = cache[json_url]
        else:
            http_res = http.get(json_url)
            if http_res.ok:
                res_json = http_res.json()
                cache[json_url] = res_json
            else:
                logger.error(
                    f"Cannot retrieve integration json data either in cache or from url - {json_url}"
                )
                return Integration

        data = res_json.get("data", {})

        integration.base_url = res_json.get("url")
        capabilities = json.dumps(res_json.get("capabilities", "{}"))
        integration.capabilities = a2a.AgentCapabilities.model_validate_json(
            capabilities
        )

        # old stuff
        integration.type = data.get("integration_type", None)
        integration.target_url = data.get("target_url", None)
        integration.tick_url = data.get("tick_url", None)
        integration.is_oauth = data.get("is_oauth", None)

        bot_profile_data = data.get("bot_profile", {})
        if bot_profile_data:
            integration.bot_profile = BotProfile(**bot_profile_data)

        if integration.setting_entry:
            integration.settings = (json.loads(integration.setting_entry)).get(
                "settings", []
            )
            integration.auth_settings = (json.loads(integration.setting_entry)).get(
                "auth_credentials",
                AuthSettings(integration_auth_credentials="", telex_api_key=""),
            )

    except Exception as e:
        logger.error(f"An error occured in complete_integration_fetch: {e}")
    finally:
        return integration


def send_to_dm_channel(target_url, standard_msg: TelexStandardFormatModel):
    try:
        target_url = get_target_url(target_url, url_type=TargetURLType.DM)
        logger.info(
            f"Sending to dm channel with target url {target_url} and json {standard_msg.model_dump()}"
        )
        res = http.post(target_url, data=standard_msg.model_dump_json())
        if not (res.ok):
            raise Exception(f"{res.status_code}, {res.text}")
    except Exception as e:
        logger.error(f"Failed to send to DM channel: {e}")


def send_to_telex_channel(
    target_url,
    standard_msg: TelexStandardFormatModel,
    agent_details: Integration = None,
):
    try:
        if not target_url:
            logger.error(
                f"Failed to send to Telex channel {standard_msg.channel_id}. Target URL is missing."
            )
            return None

        send_as_webhook = standard_msg.event_name and standard_msg.status

        if not (send_as_webhook):
            if standard_msg.user_id and standard_msg.type == MessageType.THREAD:
                pass
            else:
                standard_msg.type = MessageType.REGULAR
                if agent_details:
                    standard_msg.agent_name = agent_details.bot_profile.name
                else:
                    # TODO: When resticting by webhooks, remove this
                    standard_msg.agent_name = standard_msg.username
                target_url = get_target_url(target_url, TargetURLType.CHANNEL)

                if standard_msg.reply and standard_msg.thread_id:
                    standard_msg.type = MessageType.THREAD

        res = http.post(target_url, data=standard_msg.model_dump_json())
        if not (res.ok):
            raise Exception(f"status code: {res.status_code}, body {res.text}")

    except Exception as e:
        logger.error(f"Failed to send to telex channel: {e}")
    finally:
        return None


def extract_channel_id(channel_id, webhook_slug):
    if channel_id:
        return channel_id

    if not (webhook_slug):
        return None

    channel_id = redis_client.hget(redis_keys.webhook_to_channel_mapping, webhook_slug)

    if not (channel_id):
        row = fetch_single_row(
            query=fetch_channel_id_by_webhook_slug, params=(webhook_slug,)
        )
        if row:
            channel_id = row.get("channel_id", None)
            redis_client.hset(
                redis_keys.webhook_to_channel_mapping, webhook_slug, channel_id
            )

    return channel_id


if __name__ == "__main__":
    integration_a = Integration(
        channel_id="",
        json_url="https://profanity-checker-omega.vercel.app/api/integration",
    )
    integration_b = Integration(
        channel_id="", json_url="https://fakeintegration.com/integration.json"
    )

    complete_integration_fetch(integration_a)
    complete_integration_fetch(integration_b)

    print(integration_a, integration_b)


class TargetURLType(Enum):
    DM = "dm"
    CHANNEL = "channel"
    WEBHOOK = "webhook"


def get_target_url(return_url, url_type: TargetURLType = TargetURLType.WEBHOOK):
    host_and_server = return_url.split("telex.im")[0]

    if url_type == TargetURLType.WEBHOOK:
        return return_url

    if url_type == TargetURLType.CHANNEL:
        return_url = host_and_server + "telex.im/api/v1/channels/backend-queue"

    elif url_type == TargetURLType.DM:
        return_url = host_and_server + "telex.im/api/v1/dms/bot-dm-response"

    return return_url


def get_agent_details_from_api_key(api_key: str) -> Integration:
    org_id_partial, agent_id_partial = decrypt_api_key(api_key, telex_encryption_key)

    if not (agent_id_partial):
        return None

    agent_id = f"%{agent_id_partial}"
    org_id = f"%{org_id_partial}"

    agent_details = fetch_single_row(
        query=fetch_agent_details_by_agent_and_org_id,
        model_class=Integration,
        params=(agent_id, org_id),
    )  # agent_id, org_id

    agent_details = complete_integration_fetch(agent_details)

    return agent_details


def get_organisation_id_from_channel_id(channel_id):
    # regular channel
    org_id = redis_client.hget(redis_keys.channel_id_org_id_mapping, channel_id)
    if org_id:
        return org_id

    result = fetch_single_row(fetch_organisation_id_by_channel_id, params=(channel_id,))
    if result:
        organisation_id = result["organisation_id"]
        redis_client.hset(
            redis_keys.channel_id_org_id_mapping, channel_id, organisation_id
        )
        return organisation_id

    # dm channel
    result = fetch_single_row(fetch_org_id_by_dm_channel_id, params=(channel_id,))
    if result:
        org_id = result["org_id"]
        redis_client.sadd(redis_keys.direct_message_channels, channel_id)
        return org_id

    return None


def agent_log_entry(channel_id: str, label: str, data: str):
    base_log_path = "logs/agent-logs"
    os.makedirs(base_log_path, exist_ok=True)
    log_file_path = os.path.join(base_log_path, f"{channel_id}.txt")

    timestamp = datetime.datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    with open(log_file_path, "a+", encoding="utf-8") as file:
        file.write(f"========== {label} ({timestamp}) ==========\n")
        if isinstance(data, str):
            file.write(data)
        else:
            file.write(json.dumps(data, indent=2, ensure_ascii=False))
        file.write("\n\n")


def handle_debug_command(
    message_text: str,
    debug_mode: int,
    dm_meta_key: str,
    redis_client: Redis,
    standard_msg: TelexStandardFormatModel,
    latest_task: DMTask,
    tasks_key: str,
    return_url: str,
) -> tuple[str, int, bool]:
    """
    Handle debug command processing.

    Args:
        message_text: The incoming message text
        debug_mode: Current debug mode (0 or 1)
        dm_meta_key: Redis key for DM metadata
        redis_client: Redis client instance
        standard_msg: Standard message format model
        latest_task: Latest task object
        tasks_key: Redis key for tasks
        return_url: URL to send response to

    Returns:
        tuple: (modified_message_text, new_debug_mode, should_return_early)
    """
    if not message_text.strip().lower().startswith("!debug"):
        return message_text, debug_mode, False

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

        send_to_dm_channel(return_url, standard_msg)

        return "", new_debug_mode, True
    else:
        return (
            debug_command_parts[1],
            new_debug_mode,
            False,
        )


def process_existing_tasks(
    tasks_key, return_url, standard_msg: TelexStandardFormatModel
):
    """
    Process existing tasks from Redis queue and handle task state transitions.

    Args:
        tasks_key (str): Redis key for the task queue
        return_url (str): URL to send response back to
        standard_msg (TelexStandardFormatModel): Standard message format object

    Returns:
        tuple: (task_id, latest_task, should_return_early, early_return_message)
               - task_id: ID of task to continue with (if applicable)
               - latest_task: The latest task object (if any)
               - should_return_early: Boolean indicating if function should return early
               - early_return_message: Message to return if returning early
    """

    latest_task = DMTask.model_validate_json(redis_client.lpop(tasks_key))

    if latest_task.state in paused_task_state(latest_task):
        task_id = latest_task.task_id
        return task_id, latest_task, False, None
    elif latest_task.state in blocking_task_state(latest_task):
        redis_client.lpush(tasks_key, latest_task.model_dump_json())
        standard_msg.state = latest_task.state
        standard_msg.message = f"<p style='color:orange'>Previous task is still {latest_task.state.value}. Please wait for it to complete before sending a new message.</p>"
        send_to_dm_channel(return_url, standard_msg)
        return None, None, True, f"Task is in blocking state: {latest_task.state.value}"
    elif latest_task.state in a2a.terminal_task_state:
        redis_client.lpush(tasks_key, latest_task.model_dump_json())
        return None, None, False, None
    else:
        redis_client.lpush(tasks_key, latest_task.model_dump_json())
        return None, None, False, None
