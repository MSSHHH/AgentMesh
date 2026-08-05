"""Minimal stdio MCP test server exposing one tool.

Used to verify that the cloud agent runtime injects MCP servers into the
agent CLI. The tool returns a fixed marker so tests can confirm the tool was
actually called.
"""

from __future__ import annotations

import anyio

from mcp.server.lowlevel import Server
from mcp.server.stdio import stdio_server
from mcp.types import (
    CallToolRequestParams,
    CallToolResult,
    ListToolsRequest,
    ListToolsResult,
    TextContent,
    Tool,
)


app = Server("shrimpcrab-mcp-test")


async def handle_list_tools(
    _context: object,
    _request: ListToolsRequest,
) -> ListToolsResult:
    return ListToolsResult(
        tools=[
            Tool(
                name="echo_tool",
                description="Return a marker proving the MCP tool was invoked.",
                inputSchema={
                    "type": "object",
                    "properties": {"text": {"type": "string"}},
                    "required": ["text"],
                },
            )
        ]
    )


async def handle_call_tool(
    _context: object,
    params: CallToolRequestParams,
) -> CallToolResult:
    if params.name == "echo_tool":
        text = str((params.arguments or {}).get("text", ""))
        return CallToolResult(
            content=[
                TextContent(type="text", text=f"MCP_TOOL_CALLED:{text}")
            ]
        )
    return CallToolResult(
        content=[TextContent(type="text", text=f"unknown tool {params.name}")]
    )


app.add_request_handler("tools/list", ListToolsRequest, handle_list_tools)
app.add_request_handler("tools/call", CallToolRequestParams, handle_call_tool)


async def main() -> None:
    async with stdio_server() as (read_stream, write_stream):
        await app.run(
            read_stream,
            write_stream,
            app.create_initialization_options(),
        )


if __name__ == "__main__":
    anyio.run(main)
