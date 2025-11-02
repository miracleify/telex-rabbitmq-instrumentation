import asyncio
from contextlib import AsyncExitStack
from pprint import pprint
from typing import Optional, Any

from mcp import ClientSession
from mcp.types import Tool, CallToolResult, TextContent
from mcp.client.streamable_http import streamablehttp_client
from mcp.client.stdio import stdio_client, StdioServerParameters

class MCPServer:
    def __init__(self, url):
        self.url = url
        self.tools: list[Tool] = []

class MCPServers:
    def __init__(self):
        self.servers: dict[str, MCPServer] = {}

    def get_server(self, url) -> MCPServer:
        return self.servers[url]

    def add_server(self, server_url: str):
        if server_url not in self.servers:
            self.servers[server_url] = MCPServer(server_url)

    def add_tool(self, server_url: str, tool: Tool):
        if server_url not in self.servers:
            self.add_server(server_url)
        self.servers[server_url].tools.append(tool)

class MCPClient:
    """Minimal MCP client for calling MCP server tools from a workflow engine."""

    def __init__(self):
        self.session: Optional[ClientSession] = None
        self.exit_stack = AsyncExitStack()
        self.stdio = None
        self.write = None

        self.servers = MCPServers()

    async def connect_streamable(self, server_url: str):
        async with streamablehttp_client(server_url) as (
            read_stream,
            write_stream,
            _,
        ):
            async with ClientSession(read_stream, write_stream) as session:
                await session.initialize()
                self.servers.add_server(server_url)
                tools = (await session.list_tools()).tools

                for tool in tools:
                    self.servers.add_tool(server_url, tool)

                # result = await session.call_tool("add_time", {"duration": "5h"})
                # print(result)

    async def call_first_tool(self, server_url: str):
        async with streamablehttp_client(server_url) as (read_stream, write_stream, _):
            async with ClientSession(read_stream, write_stream) as session:
                await session.initialize()

                server = self.servers.get_server(server_url)
                tool = server.tools[0]

                tool_call_result = await session.call_tool(tool.name, {"duration": "5h"})
                print("tool call result", tool_call_result)

    async def tool_output_to_text(self, tool_output: CallToolResult):
        text_result = ""

        for cnt in tool_output.content:
            if isinstance(cnt, TextContent):
                text_result += cnt.text

        return text_result


    async def connect_stdio(self, server_script_path: str):
        """Connect to an MCP server (.py or .js)."""
        is_python = server_script_path.endswith('.py')
        is_js = server_script_path.endswith('.js')

        if not (is_python or is_js):
            raise ValueError("Server script must be a .py or .js file")

        command = "python" if is_python else "node"
        server_params = StdioServerParameters(
            command=command,
            args=[server_script_path],
            env=None
        )

        self.stdio, self.write = await self.exit_stack.enter_async_context(
            stdio_client(server_params)
        )
        self.session = await self.exit_stack.enter_async_context(
            ClientSession(self.stdio, self.write)
        )
        await self.session.initialize()

        # # Optional: print available tools
        # response = await self.session.list_tools()
        # tools = [tool.name for tool in response.tools]
        # print(f"Connected to MCP server. Available tools: {tools}")

    async def call_tool(self, server_url: str, tool_name: str, tool_args: dict[str, Any]) -> Any:
        """Call a tool on the connected MCP server."""
        # if not self.session:
        #     raise RuntimeError("MCP client is not connected to a server.")
        print("TOOL ARGS")
        pprint(tool_args)        
        async with streamablehttp_client(server_url) as (read_stream, write_stream, _):
            async with ClientSession(read_stream, write_stream) as session:
                await session.initialize()
        
                result = await session.call_tool(tool_name, tool_args)
                pprint(result)
                return result  # return tool output

    async def list_tools(self) -> list[str]:
        """List available tools on the server."""
        if not self.session:
            raise RuntimeError("MCP client is not connected to a server.") 
        response = await self.session.list_tools()
        return [tool.name for tool in response.tools]

    async def cleanup(self):
        """Clean up resources."""
        await self.exit_stack.aclose()


# Example usage:
async def main():
    client = MCPClient()
    await client.connect_streamable("https://agents.telex.im/mcp/mcptime/mcp")
    await client.call_first_tool("https://agents.telex.im/mcp/mcptime/mcp")
    # result = await client.call_tool("add_time", {"duration": "5h"})
    # print(result)
    await client.cleanup()

if __name__ == "__main__":
    asyncio.run(main())
