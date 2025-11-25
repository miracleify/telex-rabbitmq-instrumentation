from .a2a_node_executor import A2ANodeExecutor
from .mcp_node_executor import MCPNodeExecutor
from .llm_node_executor import LLMNodeExecutor
from .n8n_node_executor import N8NNodeExecutor
from ..helper_classes.orchestrator_executor_helpers import WorkflowExecutionContext

class WorkflowNodeRouter:
    """Routes execution to appropriate node executor"""

    def __init__(self, context: WorkflowExecutionContext):
        self.context = context
        self.llm_executor = LLMNodeExecutor(context)
        self.mcp_executor = MCPNodeExecutor(context)
        self.a2a_executor = A2ANodeExecutor(context)
        self.n8n_executor = N8NNodeExecutor(context)

    async def execute_current_node(self):
        """Execute the current node based on its type"""
        
        if self.context.current_node.is_trigger_node:
            self.context.workflow_tree.move_to_next_node()

        elif self.context.current_node.is_n8n_llm_node:
            self.context.skill_output = self.llm_executor.execute()

        elif self.context.current_node.is_mcp_node:
            self.context.skill_output = await self.mcp_executor.execute()

        elif self.context.current_node.is_n8n_node:
            self.context.skill_output = self.n8n_executor.execute()

        else:
            # A2A Agent execution
            self.a2a_executor.execute()
