"""
Task processing and state handling utilities
"""

from typing import Tuple, Optional
from redis import Redis
from telex_queue_processor.models.integrations import (
    TelexStandardFormatModel,
    DMTask,
)
import telex_queue_processor.models.a2a as a2a
from .channel_manager import ChannelManager
from .message_sender import MessageSender


class TaskManager:
    """Manages task processing and state handling"""

    def __init__(
        self,
        redis_client: Redis,
        channel_manager: ChannelManager,
        message_sender: MessageSender = None,
    ):
        self.redis_client = redis_client
        self.message_sender = message_sender or MessageSender()
        self.channel_manager = channel_manager

    def process_existing_tasks(
        self, tasks_key: str, return_url: str, standard_msg: TelexStandardFormatModel
    ) -> Tuple[Optional[str], Optional[DMTask], bool, Optional[str]]:
        """
        Process existing tasks from Redis queue and handle task state transitions.

        Args:
            tasks_key: Redis key for the task queue
            return_url: URL to send response back to
            standard_msg: Standard message format object

        Returns:
            tuple: (task_id, latest_task, should_return_early, early_return_message)
        """
        latest_task = DMTask.model_validate_json(self.redis_client.lpop(tasks_key))

        if latest_task.is_in_paused_state:
            task_id = latest_task.task_id
            return task_id, latest_task, False, None
        elif latest_task.is_in_blocking_state:
            self.channel_manager.add_task_to_channel(latest_task)
            standard_msg.state = latest_task.state
            standard_msg.message = f"<p style='color:orange'>Previous task is still {latest_task.state.value}. Please wait for it to complete before sending a new message.</p>"
            self.message_sender.send_to_dm_channel(standard_msg)
            return (
                None,
                None,
                True,
                f"Task is in blocking state: {latest_task.state.value}",
            )
        elif latest_task.state in a2a.terminal_task_state:
            self.channel_manager.add_task_to_channel(latest_task)
            return None, None, False, None
        else:
            self.channel_manager.add_task_to_channel(latest_task)
            return None, None, False, None