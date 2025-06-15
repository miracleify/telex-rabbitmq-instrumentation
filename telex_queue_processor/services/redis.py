import redis
from telex_queue_processor.config.logger import logger
from telex_queue_processor.config.app_config import AppConfig


class RedisService:
    """
    Manages Redis client connections and configuration
    """

    def __init__(self, config: AppConfig):
        try:
            redis_port = int(config.redis_port)
            redis_db = int(config.redis_db)
            redis_host = config.redis_url or "localhost"

            self.client = redis.Redis(
                host=redis_host,
                port=redis_port,
                db=redis_db,
                decode_responses=True,  # Return strings instead of bytes
            )
            logger.info("✅ RedisService initialized with AppConfig.")
        except (TypeError, ValueError) as e:
            logger.error(f"❌ Error initializing Redis client: {e}")
            raise RuntimeError(f"Invalid Redis configuration: {e}")

    def get_client(self) -> redis.Redis:
        return self.client


class RedisKeys:
    """
    Centralized Redis key constants
    """
    direct_message_channels = "direct_message_channels"
    channel_id_org_id_mapping = "channel_id_org_id_mapping"
    integration_schedule = "integration_schedule"
    webhook_to_channel_mapping = "webhook_to_channel_mapping"
    agents_in_channel = "agents_in_channel"
    channel_tasks_prefix = "channel_tasks_"
    channel_meta_prefix = "channel_meta_"
    debug_mode = "debug_mode"
    task_list = "task_list"
    downstream_agent_tasks_prefix = "agent:tasks:"


redis_keys = RedisKeys()
