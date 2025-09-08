"""
Response handling for A2A communication
"""

from typing import Union, Optional, List
from copy import deepcopy
from redis import Redis
from telex_queue_processor.models.integrations import (
    TelexStandardFormatModel,
    DMTask,
)
import telex_queue_processor.models.a2a as a2a
from telex_queue_processor.models.workflow_tree import (
    WorkflowTree,
)
from telex_queue_processor.models.orchestrator import WorkflowExecutionStatus
from telex_queue_processor.config.structlogging import log
from telex_queue_processor.services.http_client import HttpClient
from telex_queue_processor.core.database import DatabaseService
from telex_queue_processor.config.app_config import AppConfig
from .helper_types import MessageParts, WorkflowUpdate, ResponseContext
from .channel_manager import ChannelManager
from .message_sender import MessageSender


class ResponseManager:
    """Manages response handling for A2A communication"""

    def __init__(
        self,
        *,
        redis_client: Redis,
        db_service: DatabaseService,
        config: AppConfig,
        logger,
    ):
        self.redis_client = redis_client
        self.channel_manager = ChannelManager(
            redis_client=self.redis_client, db_service=db_service
        )
        self.config = config
        self.message_sender = MessageSender(http_client=HttpClient(), config=config, logger=logger)
        self.logger = logger

    def _extract_message_parts(
        request: a2a.SendMessageRequest, mime_type_filter: Optional[list[str]] = None
    ) -> MessageParts:
        """
        Reusable function to extract text and file parts from a request.

        Args:
            request: The incoming message request
            mime_type_filter: Optional MIME type to filter files by (e.g., 'application/pdf')

        Returns:
            Tuple of (user_input_text, text_parts_list, file_parts_list)
        """
        text_parts = [
            part.text for part in request.params.message.parts if part.kind == "text"
        ]

        file_parts = [
            part.file
            for part in request.params.message.parts
            if part.kind == "file" and part.file.bytes
        ]

        data_parts = [
            part.data for part in request.params.message.parts if part.kind == "data"
        ]

        if mime_type_filter:
            file_parts = [
                part for part in file_parts if part.mimeType in mime_type_filter
            ]

        joined_text = "\n".join(text_parts)

        return MessageParts(joined_text, text_parts, file_parts, data_parts)

    def custom_text_for_status(self, task: a2a.Task):
        mapping = {
            a2a.TaskState.working: "Task is being worked on",
            a2a.TaskState.submitted: "Task has been submitted",
            a2a.TaskState.input_required: "Task requires additional input",
            a2a.TaskState.completed: "Task has completed",
            a2a.TaskState.canceled: "Task was cancelled",
            a2a.TaskState.failed: "Task failed",
            a2a.TaskState.rejected: "Task rejected",
            a2a.TaskState.auth_required: "Task requires additional auth",
            a2a.TaskState.unknown: "Task state is unknown",
        }

        return a2a.TextPart(text=mapping[task.status.state])

    def _extract_status_parts(self, task: a2a.Task) -> list:
        """Extract status parts from a task."""
        if task.status.message:
            return task.status.message.parts
        return [self.custom_text_for_status(task)]

    def _extract_artifact_parts(self, task: a2a.Task) -> list:
        """Extract parts from all artifacts in a task."""
        parts = []
        if task.artifacts:
            for artifact in task.artifacts:
                parts.extend(artifact.parts)
        return parts

    def preload_standard_msg_with_a2a_parts(
        self,
        response: Union[a2a.Message, a2a.Task],
        standard_msg: TelexStandardFormatModel,
        reset_existing_content: bool = False,
    ):
        status_parts = []
        parts = []

        if isinstance(response, a2a.Message):
            parts = response.parts
        elif isinstance(response, a2a.Task):
            status_parts = self._extract_status_parts(response)
            artifact_parts = self._extract_artifact_parts(response)
            parts.extend(artifact_parts)

        return self.extract_media_and_text_parts(
            message_parts=parts,
            standard_msg=standard_msg,
            status_parts=status_parts,
            reset_existing_content=reset_existing_content,
        )

    def get_workflow_update_from_a2a_response(
        self, *, a2a_response: a2a.SendMessageResponse, workflow_tree: WorkflowTree
    ) -> WorkflowUpdate:
        """
        Determines the appropriate workflow update based on an A2A task response.

        Examines the task status and current workflow position to decide whether
        the workflow should advance, complete, or remain unchanged.

        Returns:
            WorkflowUpdate: Suggested changes to the workflow execution.
        """
        result = a2a_response.result
        update = WorkflowUpdate()

        if not result or not isinstance(result, a2a.Task):
            return update

        log.info(
            "A2A response is a Task",
            status=a2a_response.result.status.state,
            is_terminal=a2a_response.result.status.is_terminal,
        )

        update.current_task_id = a2a_response.result.id

        if a2a_response.result.status.is_terminal:
            update.current_task_id = None  # if terminal, task id won't matter anymore

            if a2a_response.result.status.state == a2a.TaskState.completed:
                next_agents = workflow_tree.get_next_agents()

                log.info(
                    "Task completed",
                    next_agents_count=len(next_agents),
                    current_agent=workflow_tree.current_agent.id,
                )

                if len(next_agents) > 0:
                    update.next_step_id = next_agents[0].id
                    update.trigger_next_step = True
                    log.info(
                        "Step completed; will trigger next step",
                        next_agent_id=update.next_step_id,
                    )

                else:
                    update.new_status = WorkflowExecutionStatus.completed
                    log.info("Workflow should be marked completed")

        elif a2a_response.result.status.is_paused:
            log.info("Task is paused", agent_id=workflow_tree.current_agent.id)

        elif a2a_response.result.status.is_pending:
            log.info("Task is pending", agent_id=workflow_tree.current_agent.id)

        return update

    def add_part_to_standard_msg(
        self,
        standard_msg: TelexStandardFormatModel,
        part: a2a.Part,
        italic: bool = False,
    ):
        if part.kind == "text":
            text = f"<i>{part.text}</i>" if italic else part.text
            standard_msg.message += f"{text}<br />"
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

        return standard_msg

    def extract_media_and_text_parts(
        self,
        *,
        message_parts: List[a2a.Part],
        status_parts: Optional[List[a2a.Part]] = None,
        standard_msg: TelexStandardFormatModel,
        reset_existing_content: bool = False,
    ) -> TelexStandardFormatModel:
        standard_msg = deepcopy(standard_msg)

        if not standard_msg.media:
            standard_msg.media = []

        if reset_existing_content:
            standard_msg.media = []
            standard_msg.message = ""

        standard_msg.message = standard_msg.message.strip()

        if status_parts:
            for part in status_parts:
                self.add_part_to_standard_msg(standard_msg, part, italic=True)

        for part in message_parts:
            self.add_part_to_standard_msg(standard_msg, part, italic=False)

        return standard_msg

    def handle_send_message_success_response(self, context: ResponseContext):
        """Handle successful send message response"""
        result = context.a2a_response.result

        if isinstance(result, a2a.Task):
            self._handle_task_response(context, result)
        elif isinstance(result, a2a.Message):
            self._handle_message_response(context, result)

        # Send response based on conversation type
        if context.is_dm_conversation:
            self.message_sender.send_to_dm_channel(context.standard_msg)
        else:
            self.message_sender.send_to_telex_channel(
                context.standard_msg, context.agent
            )

    def _handle_task_response(self, context: ResponseContext, result: a2a.Task):
        """Handle task-type response"""
        task_state = result.status.state
        task_id = result.id

        context.standard_msg.state = task_state
        context.standard_msg = self.preload_standard_msg_with_a2a_parts(
            result, context.standard_msg
        )

        if context.debug_mode:
            context.standard_msg.message += (
                f"<div><i>Current task state: {task_state}</i></div>"
            )

        # Create and add task to channel
        task = DMTask(
            task_id=task_id,
            state=task_state,
            agent=context.agent,
            return_url=context.return_url,
            channel_id=context.channel_id,
            org_id=context.org_id,
            supports_push_notification=context.supports_push_notifications or False,
        )

        if task_state not in a2a.terminal_task_state:
            print(f"Task is in {task_state} state")

        self.channel_manager.add_task_to_channel(task)

    def _handle_message_response(self, context: ResponseContext, result: a2a.Message):
        """Handle message-type response"""
        context.standard_msg = self.extract_media_and_text_parts(
            message_parts=result.parts, standard_msg=context.standard_msg
        )

        if context.latest_task:
            self.channel_manager.add_task_to_channel(context.latest_task)

    def handle_send_message_error_response(self, context: ResponseContext):
        """Handle error response from send message"""
        error = context.a2a_response.error
        context.standard_msg.message += f"<p style='color:red'>{error.message}</p>"

        if isinstance(error.data, str):
            context.standard_msg.message += f"<p style='color:red'>{error.data}</p>"

        if context.latest_task:
            self.channel_manager.add_task_to_channel(context.latest_task)

        self.message_sender.send_to_dm_channel(context.standard_msg)
