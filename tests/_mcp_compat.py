"""Read MCP server results the same way on mcp 1.x (FastMCP) and 2.x (MCPServer)."""

from typing import Any


def tool_text(result: Any) -> str:
    """The text a tool call returned.

    mcp 2.x ``call_tool`` returns a ``CallToolResult``; mcp 1.x returns
    ``(content, {"result": value})`` for structured tools or a content list.
    """
    structured = getattr(result, "structured_content", None)
    if isinstance(structured, dict) and "result" in structured:
        return str(structured["result"])
    content = getattr(result, "content", None)
    if content is not None:
        result = content
    if isinstance(result, tuple) and len(result) == 2:
        meta = result[1]
        if isinstance(meta, dict) and "result" in meta:
            return str(meta["result"])
    if isinstance(result, list) and result:
        first = result[0]
        if hasattr(first, "text"):
            return first.text
    return str(result)


def input_schema(tool: Any) -> dict:
    """A listed tool's JSON input schema (``input_schema`` on 2.x, ``inputSchema`` on 1.x)."""
    schema = getattr(tool, "input_schema", None)
    return schema if schema is not None else tool.inputSchema
