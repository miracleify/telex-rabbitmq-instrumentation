from uuid import uuid4
from telex_queue_processor.config.structlogging import log
from telex_queue_processor.utils.async_utils import iterated_string
from .orchestrator_executor_helpers import WorkflowExecutionContext

class MessageOutputHandler:
    """Handles sending messages and streaming output"""

    def __init__(self, context: WorkflowExecutionContext):
        self.context = context

    async def send_skill_output(self):
        """Send skill output with streaming if available"""

        log.info("i'm actually getting here, The message is: ", message=self.context.standard_msg.message)

        if not self.context.standard_msg.message:
            return

        thread_id = uuid4().__str__()
        try:
            await self.context.centrifuge_service.connect(
                self.context.standard_msg.channel_id
            )
            full_msg = self.context.standard_msg.message

            try:
                async for char in iterated_string(full_msg):
                    self.context.standard_msg.message = char
                    await self.context.centrifuge_service.send_dm_message(
                        standard_msg=self.context.standard_msg, thread_id=thread_id
                    )
            except Exception as e:
                log.error("Streaming error", e=str(e))

            self.context.standard_msg.message = full_msg
            self.context.standard_msg.thread_id = thread_id
            self.context.response_manager.message_sender.send_to_dm_channel(
                self.context.standard_msg
            )

        except Exception as e:
            log.error("An error occurred", error=str(e))
        finally:
            await self.context.centrifuge_service.disconnect()

