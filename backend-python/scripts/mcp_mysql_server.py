"""MySQL MCP server (stdio) for ShrimpCrab workflow testing.

Exposes two tools:
  - list_tables: list tables in the configured database
  - query: run a read-only SELECT and return rows as JSON

Connection settings come from env vars (defaults match the local test
container started for workflow E2E verification):
  MCP_MYSQL_HOST / _PORT / _USER / _PASSWORD / _DATABASE
"""

from __future__ import annotations

import json
import os

import anyio
import pymysql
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


app = Server("shrimpcrab-mysql-mcp")


def _connection() -> pymysql.connections.Connection:
    return pymysql.connect(
        host=os.getenv("MCP_MYSQL_HOST", "127.0.0.1"),
        port=int(os.getenv("MCP_MYSQL_PORT", "3307")),
        user=os.getenv("MCP_MYSQL_USER", "root"),
        password=os.getenv("MCP_MYSQL_PASSWORD", "testpass123"),
        database=os.getenv("MCP_MYSQL_DATABASE", "shrimpcrab_mcp"),
        cursorclass=pymysql.cursors.DictCursor,
        charset="utf8mb4",
        connect_timeout=5,
        autocommit=True,
    )


async def handle_list_tools(
    _context: object,
    _request: ListToolsRequest,
) -> ListToolsResult:
    return ListToolsResult(
        tools=[
            Tool(
                name="list_tables",
                description="List all tables in the MySQL database.",
                inputSchema={"type": "object", "properties": {}},
            ),
            Tool(
                name="query",
                description=(
                    "Run a read-only SELECT query against MySQL and return rows "
                    "as JSON. Only SELECT / SHOW / DESCRIBE are allowed."
                ),
                inputSchema={
                    "type": "object",
                    "properties": {
                        "sql": {
                            "type": "string",
                            "description": "SELECT / SHOW / DESCRIBE statement",
                        }
                    },
                    "required": ["sql"],
                },
            ),
        ]
    )


async def handle_call_tool(
    _context: object,
    params: CallToolRequestParams,
) -> CallToolResult:
    def ok(text: str) -> CallToolResult:
        return CallToolResult(content=[TextContent(type="text", text=text)])

    try:
        if params.name == "list_tables":
            with _connection() as conn, conn.cursor() as cur:
                cur.execute("SHOW TABLES")
                rows = [list(row.values()) for row in cur.fetchall()]
            return ok(json.dumps({"tables": rows}, ensure_ascii=False))

        if params.name == "query":
            sql = str((params.arguments or {}).get("sql", "")).strip()
            if not sql:
                return ok(json.dumps({"error": "sql 不能为空"}, ensure_ascii=False))
            first = sql.split(None, 1)[0].upper() if sql.split(None, 1) else ""
            if first not in {"SELECT", "SHOW", "DESCRIBE", "DESC", "EXPLAIN"}:
                return ok(
                    json.dumps(
                        {"error": f"只允许只读查询，收到: {first}"},
                        ensure_ascii=False,
                    )
                )
            with _connection() as conn, conn.cursor() as cur:
                cur.execute(sql)
                rows = cur.fetchall()
            return ok(
                json.dumps(
                    {"rowCount": len(rows), "rows": rows},
                    ensure_ascii=False,
                    default=str,
                )
            )
        return ok(json.dumps({"error": f"unknown tool {params.name}"}))
    except Exception as error:  # noqa: BLE001 - surface to the caller
        return ok(json.dumps({"error": str(error)}, ensure_ascii=False))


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
