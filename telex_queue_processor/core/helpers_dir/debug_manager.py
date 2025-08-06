"""
Debug command processing utilities
"""

from typing import Tuple
from redis import Redis
from telex_queue_processor.services.redis import redis_keys
from .channel_manager import ChannelManager
from .message_sender import MessageSender
from .helper_types import DebugContext

class DebugManager:
    """Manages debug command processing"""

    def __init__(
        self,
        *,
        redis_client: Redis,
        channel_manager: ChannelManager,
        message_sender: MessageSender = None,
    ):
        self.redis_client = redis_client
        self.message_sender = message_sender or MessageSender()
        self.channel_manager = channel_manager

    def handle_debug_command(self, context: DebugContext) -> Tuple[str, int, bool]:
        """
        Handle debug command processing.

        Returns:
            tuple: (modified_message_text, new_debug_mode, should_return_early)
        """
        if not context.message_text.strip().lower().startswith("!debug"):
            return context.message_text, context.debug_mode, False

        debug_command_parts = context.message_text.strip().split(maxsplit=1)
        has_extra_text = len(debug_command_parts) > 1

        new_debug_mode = int(not context.debug_mode)
        debug_status_text = "on" if new_debug_mode else "off"

        # Update debug mode in Redis
        self.redis_client.hset(context.dm_meta_key, redis_keys.debug_mode, new_debug_mode)

        # Set debug status message
        context.standard_msg.message = (
            f"""<p style="color:blue">Debug mode {debug_status_text}</p>"""
        )

        if not has_extra_text:
            # No additional text after debug command - send response and return early
            if context.latest_task is not None:
                self.channel_manager.add_task_to_channel(context.latest_task)

            self.message_sender.send_to_dm_channel(context.standard_msg)
            return "", new_debug_mode, True
        else:
            # Additional text after debug command - continue processing with that text
            return debug_command_parts[1], new_debug_mode, False