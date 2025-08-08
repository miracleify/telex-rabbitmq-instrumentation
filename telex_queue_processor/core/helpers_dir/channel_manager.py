"""
Channel management utilities for operations and mappings
"""

from uuid import uuid4
from typing import Optional, List
from redis import Redis
from telex_queue_processor.models.integrations import DMTask
from telex_queue_processor.queries.integrations import (
    fetch_org_id_by_dm_channel_id,
    fetch_organisation_id_by_channel_id,
    fetch_channel_id_by_webhook_slug,
)
from telex_queue_processor.services.redis import redis_keys
from telex_queue_processor.core.database import DatabaseService


class ChannelManager:
    """Manages channel operations and mappings"""

    def __init__(self, db_service: DatabaseService, redis_client: Redis):
        self.redis_client = redis_client
        self.db_service = db_service

    def extract_channel_id(
        self, channel_id: str = None, webhook_slug: str = None
    ) -> Optional[str]:
        """
        Extract channel ID from channel_id or webhook_slug

        Args:
            channel_id: Direct channel ID
            webhook_slug: Webhook slug to resolve

        Returns:
            Channel ID if found
        """
        if channel_id:
            return channel_id

        if not webhook_slug:
            return None

        channel_id = self.redis_client.hget(
            redis_keys.webhook_to_channel_mapping, webhook_slug
        )

        if not channel_id:
            row = self.db_service.fetch_single_row(
                query=fetch_channel_id_by_webhook_slug, params=(webhook_slug,)
            )
            if row:
                channel_id = row.get("channel_id", None)
                self.redis_client.hset(
                    redis_keys.webhook_to_channel_mapping, webhook_slug, channel_id
                )

        return channel_id

    def get_organisation_id_from_channel_id(self, channel_id: str) -> Optional[str]:
        """
        Get organisation ID from channel ID

        Args:
            channel_id: Channel ID to lookup

        Returns:
            Organisation ID if found
        """
        # regular channel
        org_id = self.redis_client.hget(
            redis_keys.channel_id_org_id_mapping, channel_id
        )
        if org_id:
            return org_id

        result = self.db_service.fetch_single_row(
            fetch_organisation_id_by_channel_id, params=(channel_id,)
        )
        if result:
            organisation_id = result["organisation_id"]
            self.redis_client.hset(
                redis_keys.channel_id_org_id_mapping, channel_id, organisation_id
            )
            return organisation_id

        # dm channel
        result = self.db_service.fetch_single_row(
            fetch_org_id_by_dm_channel_id, params=(channel_id,)
        )
        if result:
            org_id = result["org_id"]
            self.redis_client.sadd(redis_keys.direct_message_channels, channel_id)
            return org_id

        return None

    def create_channel(self) -> str:
        channel_id = uuid4().hex
        self.redis_client.hset(redis_keys.direct_message_channels, channel_id, "active")
        return channel_id

    def _get_task_list_key(self, channel_id: str) -> str:
        return f"{redis_keys.channel_tasks_prefix}{channel_id}"

    def list_channels(self) -> List[str]:
        cursor = 0
        all_channels = []

        while True:
            cursor, channels = self.redis_client.sscan(
                redis_keys.direct_message_channels, cursor
            )
            all_channels.extend(channels)
            if cursor == 0:
                break

        return all_channels

    def add_task_to_channel(self, task: DMTask):
        if not task.channel_id:
            raise ValueError("DMTask must have a channel_id to be stored")
        key = self._get_task_list_key(task.channel_id)
        self.redis_client.lpush(key, task.model_dump_json())
        # self.redis_client.hset(redis_keys.direct_message_channels, task.channel_id, "active")

    def remove_task_from_channel(self, task: DMTask):
        """
        Remove a task from the channel's task list.

        Args:
            task: The DMTask object to be removed
        """
        if not task.channel_id:
            raise ValueError("DMTask must have a channel_id to be removed")

        key = self._get_task_list_key(task.channel_id)
        serialized_task = task.model_dump_json()

        self.redis_client.lrem(key, count=1, value=serialized_task)

    def get_channel_top_task(self, channel_id: str) -> DMTask | None:
        key = self._get_task_list_key(channel_id)
        raw = self.redis_client.lindex(key, 0)
        if raw:
            return DMTask.model_validate_json(raw)
        return None

    def update_task_in_channel(self, task: DMTask):
        if not task.channel_id:
            raise ValueError("DMTask must have a channel_id to be updated")
        key = self._get_task_list_key(task.channel_id)
        self.redis_client.lset(key, 0, task.model_dump_json())

    def list_tasks_in_channel(self, channel_id: str) -> list[DMTask]:
        key = self._get_task_list_key(channel_id)
        raw_tasks = self.redis_client.lrange(key, 0, -1)
        return [DMTask.model_validate_json(t) for t in raw_tasks]