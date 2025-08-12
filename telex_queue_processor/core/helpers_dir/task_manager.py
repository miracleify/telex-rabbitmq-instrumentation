"""
Task processing and state handling utilities
"""

from typing import Tuple, Optional
from redis import Redis
from telex_queue_processor.models.integrations import DMTask
import telex_queue_processor.models.a2a as a2a
from .channel_manager import ChannelManager
from .message_sender import MessageSender
from .helper_types import DMContext, ExistingTaskProcessingResult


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
        self, dm_context: DMContext
    ) -> ExistingTaskProcessingResult:
        """
        Process existing tasks from Redis queue and handle task state transitions.

        Args:
            tasks_key: Redis key for the task queue
            return_url: URL to send response back to
            standard_msg: Standard message format object

        Returns:
            tuple: (task_id, latest_task, should_return_early, early_return_message)
        """
        if not self.redis_client.exists(dm_context.tasks_key):
            return ExistingTaskProcessingResult()

        latest_task = DMTask.model_validate_json(
            self.redis_client.lpop(dm_context.tasks_key)
        )

        if latest_task.is_in_paused_state:
            task_id = latest_task.task_id
            return ExistingTaskProcessingResult(
                task_id=task_id, latest_task=latest_task
            )
        elif latest_task.is_in_blocking_state:
            self.channel_manager.add_task_to_channel(latest_task)
            dm_context.standard_msg.state = latest_task.state
            dm_context.standard_msg.message = f"<p style='color:orange'>Previous task is still {latest_task.state.value}. Please wait for it to complete before sending a new message.</p>"
            self.message_sender.send_to_dm_channel(dm_context.standard_msg)

            return ExistingTaskProcessingResult(
                should_return_early=True,
                early_return_message=f"Task is in blocking state: {latest_task.state.value}",
            )

        elif latest_task.state in a2a.terminal_task_state:
            self.channel_manager.add_task_to_channel(latest_task)
            return ExistingTaskProcessingResult()
        else:
            self.channel_manager.add_task_to_channel(latest_task)
            return ExistingTaskProcessingResult()
