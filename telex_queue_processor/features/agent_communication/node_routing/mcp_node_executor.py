from ..helper_classes.orchestrator_executor_helpers import WorkflowExecutionContext

class MCPNodeExecutor:
    """Handles execution of MCP nodes"""

    def __init__(self, context: WorkflowExecutionContext):
        self.context = context

    def execute(self) -> str:
        """Execute MCP node and return output"""
        self.context.mcp_client.connect_streamable(
            self.context.current_node.parameters.server_url
        )
        result = self.context.mcp_client.call_tool(
            self.context.current_node.parameters.tool_name,
            self.context.current_node.parameters.tool_params,
        )
        return self.context.mcp_client.tool_output_to_text(result)
