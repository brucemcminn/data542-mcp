"""The data542 MCP server: four read-only tools over the data542.com lake."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any, Literal

import yaml
from mcp.server.mcpserver import MCPServer
from mcp.server.mcpserver.exceptions import ToolError
from mcp.server.transport_security import TransportSecuritySettings
from mcp_types import ToolAnnotations

import lake
from sql_guard import SqlRejected

HERE = Path(__file__).resolve().parent
PIPELINES = {
    p.stem: yaml.safe_load(p.read_text(encoding="utf-8")) for p in sorted((HERE / "pipelines").glob("*.yaml"))
}
READ_ONLY = ToolAnnotations(readOnlyHint=True, destructiveHint=False, idempotentHint=True, openWorldHint=False)

# Set when S3 or a file layout breaks. The Lambda handler turns it into a Lambda
# error so the CloudWatch alarm fires. Bad SQL from a caller does not set it.
lake_failures: list[str] = []


def list_datasets() -> list[dict[str, str]]:
    """List every dataset that can be queried, with a one-line description of each. Call this first."""
    return [{"name": name, "description": ds["description"]} for name, ds in lake.DATASETS.items()]


def get_data_definitions(dataset: str) -> dict[str, Any]:
    """Get one dataset's grain, refresh schedule, notes, and columns with types and units.

    Read this before writing SQL: the notes cover known quirks in the data.
    """
    ds = lake.DATASETS.get(dataset)
    if ds is None:
        raise ToolError(f"Unknown dataset '{dataset}'. The datasets are: {', '.join(lake.DATASETS)}.")
    return {
        "name": dataset,
        "status": ds["status"],
        "description": ds["description"],
        "pipeline": ds["pipeline"],
        "grain": ds["grain"],
        "refresh_schedule": ds["refresh_schedule"],
        "notes": ds.get("notes", []),
        "columns": [
            {"name": c["name"], "type": c["type"], "unit": c.get("unit"), "description": c["description"]}
            for c in ds["columns"]
        ],
    }


def query(sql: str) -> str:
    """Run one read-only SELECT (DuckDB SQL) on the datasets from list_datasets.

    Use dataset names as table names. Joins, CTEs, and window functions work.
    Anything other than a single SELECT on those datasets is rejected. At most 500
    rows come back, and truncated is true when there were more, so aggregate or
    filter in SQL rather than pulling raw rows.

    Returns JSON with columns, rows, row_count, and truncated.
    """
    try:
        # Compact JSON: indented rows would cost the model several times the tokens.
        return json.dumps(lake.run_query(sql), separators=(",", ":"), ensure_ascii=False)
    except (SqlRejected, lake.QueryError) as exc:
        raise ToolError(str(exc)) from exc
    except lake.LakeError as exc:
        lake_failures.append(str(exc))
        raise ToolError("The data could not be read from S3. This is a server problem, not your SQL.") from exc


def describe_pipeline(name: Literal["tempest-weather", "swing-trader", "currency-volatility"]) -> dict[str, Any]:
    """Explain how one pipeline is built, from its source through S3 to Power BI."""
    return PIPELINES[name]


def build_server() -> MCPServer:
    server = MCPServer(
        "data542",
        title="data542 data platform",
        instructions=(
            "Read-only access to the data behind data542.com: Tempest weather readings, swing trading scans, and "
            "currency volatility. Call list_datasets, then get_data_definitions, then query. Use describe_pipeline "
            "to explain how the data is produced. The swing trading data is a record of scan results, not advice."
        ),
        website_url="https://data542.com",
        version="1.0.0",
        log_level="WARNING",
        # subscriptions/listen holds a request open to wait for updates. This server never
        # sends any, and on Lambda each one would run until the 30-second timeout.
        subscriptions=False,
    )
    for fn in (list_datasets, get_data_definitions, describe_pipeline):
        server.tool(annotations=READ_ONLY)(fn)
    server.tool(annotations=READ_ONLY, structured_output=False)(query)
    return server


def build_app():
    """A stateless Streamable HTTP app with plain JSON responses, served at /mcp."""
    return build_server().streamable_http_app(
        streamable_http_path="/mcp",
        stateless_http=True,
        json_response=True,
        max_request_body_size=256 * 1024,
        # This is a public server with no login, so there is no Host list to enforce.
        transport_security=TransportSecuritySettings(enable_dns_rebinding_protection=False),
    )


if __name__ == "__main__":
    import uvicorn

    uvicorn.run(build_app(), host="127.0.0.1", port=8000)
