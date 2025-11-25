import copy
from typing import Any
from telex_queue_processor.config.structlogging import log
from ..helper_classes.orchestrator_executor_helpers import WorkflowExecutionContext
from telex_queue_processor.models.orchestrator import (
    WorkflowExecution,
    WorkflowExecutionStatus,
)

class WorkflowExecutionDBStateManager:
    """Manages workflow execution state and database operations"""

    def __init__(self, context: WorkflowExecutionContext):
        self.context = context

    def initialize_execution_state(self) -> WorkflowExecution:
        """Initialize and validate workflow execution state"""
        returned_workflow_execution = None

        with self.context.db_service.get_session() as session:
            workflow_execution: WorkflowExecution = session.get(
                WorkflowExecution, self.context.execution_id
            )
            if not workflow_execution:
                raise ValueError(
                    f"No workflow execution found with id {self.context.execution_id}"
                )

            # Handle terminal states
            if workflow_execution.status == WorkflowExecutionStatus.completed:
                log.info("Workflow Execution complete. Trigger a new one")
                self.context.should_exit = True
                returned_workflow_execution = copy.deepcopy(workflow_execution)

            elif workflow_execution.status == WorkflowExecutionStatus.failed:
                log.info("Workflow Execution failed. Trigger a new one.")
                self.context.should_exit = True
                returned_workflow_execution = copy.deepcopy(workflow_execution)
            else:
                # Mark as running
                workflow_execution.status = WorkflowExecutionStatus.running
                returned_workflow_execution = copy.deepcopy(workflow_execution)

            # Update context with current state
            self.context.a2a_task_id = workflow_execution.a2a_task_id
            session.commit()

        return returned_workflow_execution

    def update_workflow_execution(self, workflow_update: Any):
        """Update workflow execution in database"""
        with self.context.db_service.get_session() as session:
            workflow_execution: WorkflowExecution = session.get(
                WorkflowExecution, self.context.execution_id
            )
            workflow_execution.a2a_task_id = workflow_update.current_a2a_task_id
            if workflow_update.new_workflow_status:
                workflow_execution.status = workflow_update.new_workflow_status
            if workflow_update.next_step_name:
                workflow_execution.current_step_name = workflow_update.next_step_name
            session.commit()

    def _send_terminal_message(self, message: str):
        """Send terminal state message"""
        self.context.standard_msg.message = message
        self.context.standard_msg.media = []
        return self.context.response_manager.message_sender.send_to_telex_channel_v2(
            self.context.standard_msg
        )


