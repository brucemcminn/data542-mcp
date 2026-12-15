"""AWS Lambda entry point for the Function URL."""

from __future__ import annotations

import json
from typing import Any

from mangum import Mangum

import server


def _reply(status: int, message: str, headers: dict[str, str] | None = None) -> dict[str, Any]:
    body = {"jsonrpc": "2.0", "id": None, "error": {"code": -32600, "message": message}}
    return {"statusCode": status, "headers": {"content-type": "application/json", **(headers or {})},
            "body": json.dumps(body)}


def handler(event: dict[str, Any], context: Any) -> dict[str, Any]:
    method = event["requestContext"]["http"]["method"]
    if event.get("rawPath", "/").rstrip("/") not in ("", "/mcp"):
        return _reply(404, "Not found. The MCP endpoint is /mcp.")
    # A stateless server has no stream to hold open, and a GET stream would keep
    # the function running until it timed out. The MCP spec allows 405 here.
    if method != "POST":
        return _reply(405, "This is the data542 MCP server. It accepts POST only.", {"allow": "POST"})

    # The bare Function URL works as well as /mcp.
    event = {**event, "rawPath": "/mcp"}
    event["requestContext"] = {**event["requestContext"], "http": {**event["requestContext"]["http"], "path": "/mcp"}}

    server.lake_failures.clear()
    response = Mangum(server.build_app(), lifespan="on")(event, context)
    if server.lake_failures:
        # Count this as a Lambda error, so the errors alarm reports broken data.
        raise RuntimeError("; ".join(server.lake_failures))
    return response
