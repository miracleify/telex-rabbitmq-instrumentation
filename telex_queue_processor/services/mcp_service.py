import sys
import asyncio
import traceback
from typing import Any
from urllib.parse import urlparse

from mcp.client.session import ClientSession
from mcp.client.sse import sse_client


class MCPService:
    def __init__(self, server_url: str):
        self.server_url = server_url
        self.tools: list[Any] = []
        self.resources: list[Any] = []
        self.prompts: list[Any] = []

        if urlparse(self.server_url).scheme not in ("http", "https"):
            print("Error: Server URL must start with http:// or https://")
            sys.exit(1)

    async def connect(self):
        try:
            async with sse_client(self.server_url) as streams:
                async with ClientSession(streams[0], streams[1]) as session:
                    await session.initialize()

                    # print(f"✅ Connected to MCP server at {self.server_url}")

                    # self.tools = await session.list_tools()
                    # self.resources = await session.list_resources()
                    # self.prompts = await session.list_prompts()

                    # print("Tools:", self.tools)
                    # print("Resources:", self.resources)
                    # print("Prompts:", self.prompts)

        except Exception as e:
            print(f"❌ Error connecting to server: {e!r}")
            traceback.print_exc()
            sys.exit(1)


async def main():
    mcp_service = MCPService("https://agents.telex.im/mcp/weather/mcp")
    await mcp_service.connect()

    # You can access results here
    # print("Stored prompts:", mcp_service.prompts)


if __name__ == "__main__":
    asyncio.run(main())
