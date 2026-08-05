"""Minimal A2A test agent (AgentCard + tasks/send) for local verification.

Runs on http://127.0.0.1:8010 and answers every task with an echo plus a
fixed reply. When the caller passes ``agentConfig.mcpServers`` it connects to
each stdio MCP server, lists its tools, and runs the query tool with a SQL
statement extracted from the task text. Used to verify the platform's BYO A2A
registration, workflow node invocation, and MCP passthrough.

Usage: python scripts/a2a_test_agent.py
"""

from __future__ import annotations

import json
import re
import subprocess
import uuid

import uvicorn
from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse


app = FastAPI()


def _run_mcp_query(mcp_servers: list[dict], task_text: str) -> str:
    """Spawn the first stdio MCP server and call its query tool with the SQL
    found in the task text. Returns a JSON/text summary of the result."""

    if not mcp_servers:
        return "未收到 mcpServers 配置"
    server = mcp_servers[0]
    command = server.get("command") or ""
    args = server.get("args") or []
    if not command:
        return "MCP 配置缺少 command"
    match = re.search(r"(SELECT\b[^；`\"）\n]*;?)", task_text, re.IGNORECASE | re.DOTALL)
    sql = match.group(1).strip() if match else ""
    if not sql:
        return "任务文本中未找到 SELECT 语句"

    proc = subprocess.Popen(
        [command, *args],
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )
    assert proc.stdin is not None and proc.stdout is not None
    request_id = 0

    def request(method: str, params: dict | None = None) -> dict:
        nonlocal request_id
        request_id += 1
        payload = {
            "jsonrpc": "2.0",
            "id": request_id,
            "method": method,
            "params": params or {},
        }
        proc.stdin.write(json.dumps(payload) + "\n")
        proc.stdin.flush()
        line = proc.stdout.readline()
        return json.loads(line) if line.strip() else {}

    try:
        request(
            "initialize",
            {
                "protocolVersion": "2024-11-05",
                "capabilities": {},
                "clientInfo": {"name": "a2a-test-agent", "version": "1.0"},
            },
        )
        proc.stdin.write('{"jsonrpc":"2.0","method":"notifications/initialized"}\n')
        proc.stdin.flush()
        tools_result = request("tools/list")
        tool_names = [
            t.get("name")
            for t in (tools_result.get("result") or {}).get("tools", [])
        ]
        call_result = request(
            "tools/call",
            {
                "name": "query",
                "arguments": {"sql": sql},
            },
        )
        result = call_result.get("result") or {}
        content = result.get("content") or []
        text = "".join(
            str(item.get("text", ""))
            for item in content
            if isinstance(item, dict)
        )
        return (
            f"[A2A MCP] tools={tool_names} "
            f"query={sql} result={text}"
        )
    except Exception as error:  # noqa: BLE001 - surface to caller
        return f"[A2A MCP] error: {error}"
    finally:
        proc.terminate()
        try:
            proc.wait(timeout=3)
        except subprocess.TimeoutExpired:
            proc.kill()


@app.get("/.well-known/agentcard.json")
async def agent_card() -> dict:
    return {
        "name": "A2A 测试专家",
        "description": "本地 A2A 测试 Agent：回复一句话并回显收到的内容",
        "skills": [
            {"id": "echo", "name": "echo"},
            {"id": "reply", "name": "reply"},
        ],
        "capabilities": {"streaming": False, "pushNotifications": False},
    }


@app.post("/")
async def rpc(request: Request) -> JSONResponse:
    body = await request.json()
    method = body.get("method")
    request_id = body.get("id", "a2a-1")
    if method == "tasks/send":
        params = body.get("params") or {}
        agent_config = params.get("agentConfig") or {}
        message = params.get("message") or {}
        parts = message.get("parts") or []
        text = "".join(
            part.get("text", "") for part in parts if isinstance(part, dict)
        )
        print(f"[a2a-test-agent] received text: {text[:600]}", flush=True)
        task_id = str(uuid.uuid4().hex)
        mcp_servers = agent_config.get("mcpServers") or []
        skills = agent_config.get("skills") or []
        reply = (
            f"[A2A 测试专家] 已收到你的消息：{text[:80]}。"
        )
        if mcp_servers:
            mcp_output = _run_mcp_query(mcp_servers, text)
            reply += f"\n{mcp_output}"
        else:
            reply += "（未携带 mcpServers 配置）"
        if skills:
            reply += f"\n收到技能: {[s.get('id') for s in skills if isinstance(s, dict)]}"
        return JSONResponse(
            {
                "jsonrpc": "2.0",
                "id": request_id,
                "result": {
                    "id": task_id,
                    "status": "completed",
                    "artifacts": [
                        {
                            "parts": [
                                {
                                    "text": reply
                                }
                            ]
                        }
                    ],
                },
            }
        )
    if method == "tasks/get":
        return JSONResponse(
            {
                "jsonrpc": "2.0",
                "id": request_id,
                "result": {"id": "unknown", "status": "completed"},
            }
        )
    return JSONResponse(
        {
            "jsonrpc": "2.0",
            "id": request_id,
            "error": {"code": -32601, "message": f"method not found: {method}"},
        }
    )


if __name__ == "__main__":
    uvicorn.run(app, host="0.0.0.0", port=8010)
