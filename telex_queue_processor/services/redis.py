import os
import redis
from typing import Optional
from telex_queue_processor.config.logger import logger
from telex_queue_processor.models.a2a import TaskState
from telex_queue_processor.models.integrations import Integration
from pydantic import BaseModel

def get_redis_client():
    try:
        redis_port = int(os.getenv("REDIS_PORT", 6379))
        redis_db = int(os.getenv("REDIS_DB", 0))

        return redis.Redis(
            host="localhost",
            port=redis_port,
            db=redis_db,
            decode_responses=True,  # Add this if you want strings instead of bytes
        )
    except (TypeError, ValueError) as e:
        logger.error(f"Error initializing Redis client: {e}")
        raise RuntimeError(f"Invalid Redis configuration: {e}")


class _RedisKeys:
    direct_message_channels = "direct_message_channels"
    channel_id_org_id_mapping = "channel_id_org_id_mapping"
    integration_schedule = "integration_schedule"
    webhook_to_channel_mapping = "webhook_to_channel_mapping"
    agents_in_channel = "agents_in_channel"
    channel_tasks_prefix = "channel_tasks_"
    channel_meta_prefix = "channel_meta_"
    debug_mode = "debug_mode"
    task_list = "task_list"


redis_keys = _RedisKeys()

class DMMeta(BaseModel):
    debug_mode: bool = False

class DMTask(BaseModel):
    task_id: str
    status: TaskState
    agent: Optional[Integration] = None
    return_url: str
    channel_id: str
    org_id: str
    
class WorkingTask(DMTask):
    status: TaskState.WORKING

__all__ = ["redis_keys", "get_redis_client"]
