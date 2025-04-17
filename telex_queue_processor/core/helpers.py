import json
from enum import Enum
from typing import Optional, Tuple
from telex_queue_processor.models.integrations import (
    Integration,
    AuthSettings,
    TelexStandardFormatModel,
    MessageType,
    BotProfile,
)
from dotenv import load_dotenv
from telex_queue_processor.core.cryptography.chachapoly import decrypt_api_key
from telex_queue_processor.queries.integrations import fetch_agent_details
from telex_queue_processor.core.database import fetch_single_row
from telex_queue_processor.queries.integrations import fetch_channel_id_by_webhook_slug
from telex_queue_processor.services.custom_requests import http
from telex_queue_processor.config.logger import logger
from telex_queue_processor.services.redis import get_redis_client
from telex_queue_processor.services.env import validate_environment
from cachetools import TTLCache

load_dotenv()
env_vars = validate_environment()
telex_encryption_key = env_vars["TELEX_ENCRYPTION_KEY"]

redis_client = get_redis_client()
cache = TTLCache(maxsize=10_000, ttl=60)


def complete_integration_fetch(integration: Integration) -> Integration:
    try:
        res_json = None
        json_url = integration.json_url

        if json_url in cache:
            res_json = cache[json_url]
        else:
            res_json = (http.get(json_url)).json()
            cache[json_url] = res_json

        data = res_json.get("data", {})
        if not data:
            raise Exception(f"No data found in response from {json_url}")

        integration.type = data.get("integration_type")
        integration.target_url = data.get("target_url")
        integration.tick_url = data.get("tick_url")
        integration.is_oauth = data.get("is_oauth")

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

        logger.info(f"Sending this to telex channel {standard_msg.model_dump()}")

        if not (send_as_webhook):
            if standard_msg.user_id and standard_msg.type == "message":
                pass
            else:
                standard_msg.type = MessageType.REGULAR
                if agent_details:
                    standard_msg.agent_name = agent_details.bot_profile.name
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

    channel_id = redis_client.hget("webhook_to_channel_mapping", webhook_slug)

    if not (channel_id):
        row = fetch_single_row(
            query=fetch_channel_id_by_webhook_slug, params=(webhook_slug,)
        )
        if row:
            channel_id = row.get("channel_id", None)
            redis_client.hset("webhook_to_channel_mapping", webhook_slug, channel_id)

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

    agent_details = fetch_single_row(
        query=fetch_agent_details, model_class=Integration, params=(agent_id,)
    )
    agent_details = complete_integration_fetch(agent_details)

    return agent_details
