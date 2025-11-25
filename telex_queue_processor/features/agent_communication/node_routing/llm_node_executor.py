from ..helper_classes.orchestrator_executor_helpers import (
    WorkflowExecutionContext,
)

class LLMNodeExecutor:
    """Handles execution of LLM nodes"""

    def __init__(self, context: WorkflowExecutionContext):
        self.context = context

    def execute(self) -> str:
        """Execute LLM node and return output"""
        return self.context.llm_service.message_model(
            model=self.context.current_node.parameters.modelId.value,
            existing_messages=self.context.current_node.parameters.messages.values,
            message=(
                self.context.skill_output
                if self.context.skill_output
                else self.context.standard_msg.message
            ),
        )
