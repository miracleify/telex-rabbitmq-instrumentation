from ..helper_classes.orchestrator_executor_helpers import WorkflowExecutionContext

class MCPNodeExecutor:
    """Handles execution of MCP nodes"""

    def __init__(self, context: WorkflowExecutionContext):
        self.context = context

    async def execute(self) -> str:
        """Execute MCP node and return output"""
        # self.context.mcp_client.connect_streamable(
        #     self.context.current_node.parameters.server_url
        # )
        result = await self.context.mcp_client.call_tool(
            server_url=self.context.current_node.parameters.server_url,
            tool_name=self.context.current_node.parameters.tool_name,
            tool_args=self.context.current_node.parameters.tool_params,
        )
        text_output = await self.context.mcp_client.tool_output_to_text(result)

        self.context.standard_msg.message = text_output

        return text_output
