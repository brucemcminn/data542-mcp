"""Decide whether a piece of SQL is one SELECT over the server's own views.

Two parsers have to agree before anything runs. sqlglot walks the syntax tree
here, and DuckDB's own parser repeats the main checks in lake.run_query. The
DuckDB connection is also locked down, so this is the first of three layers.
"""

from __future__ import annotations

from collections.abc import Collection

import sqlglot
from sqlglot import exp
from sqlglot.errors import SqlglotError

MAX_SQL_CHARS = 10_000

# Anything that writes, changes settings, or is not a plain query.
_FORBIDDEN = tuple(
    getattr(exp, name)
    for name in (
        "Insert", "Update", "Delete", "Merge", "Create", "Drop", "Alter", "Copy", "Command",
        "Into", "Set", "Pragma", "Use", "Attach", "Detach", "Transaction", "Commit", "Rollback",
        "TruncateTable", "Describe", "Summarize", "Show", "Export", "Install",
    )
    if hasattr(exp, name)
)

# Functions that could reach files, settings, or other SQL text.
_FORBIDDEN_FUNCTION_PARTS = (
    "read_", "_scan", "glob", "sniff_", "getenv", "current_setting", "getvariable",
    "duckdb_", "pragma_", "query_table", "json_execute", "which_secret", "parquet_",
)


class SqlRejected(ValueError):
    """The SQL is not a single SELECT on the server's views."""


def check_sql(sql: str, views: Collection[str]) -> set[str]:
    """Return the views the SQL reads, or raise SqlRejected with a reason."""
    if not sql or not sql.strip():
        raise SqlRejected("The SQL is empty.")
    if len(sql) > MAX_SQL_CHARS:
        raise SqlRejected(f"The SQL is longer than {MAX_SQL_CHARS} characters.")
    try:
        statements = [s for s in sqlglot.parse(sql, read="duckdb") if s is not None]
    except (SqlglotError, RecursionError) as exc:
        detail = str(exc).splitlines()[0][:300] if str(exc) else "unreadable SQL"
        raise SqlRejected(f"The SQL could not be parsed: {detail}") from exc

    if len(statements) != 1:
        raise SqlRejected("Send exactly one statement.")
    root = statements[0]
    if not isinstance(root, (exp.Select, exp.SetOperation)):
        raise SqlRejected("Only a SELECT statement is allowed.")

    known = {v.lower(): v for v in views}
    cte_names = {cte.alias_or_name.lower() for cte in root.find_all(exp.CTE)}
    used: set[str] = set()

    for node in root.walk():
        if isinstance(node, _FORBIDDEN):
            raise SqlRejected(f"{type(node).__name__.upper()} is not allowed. Only a SELECT statement is.")
        if isinstance(node, exp.Table):
            if not isinstance(node.this, exp.Identifier):
                raise SqlRejected("Table functions are not allowed in FROM. Use the names from list_datasets.")
            name = node.name.lower()
            if node.args.get("db") or node.args.get("catalog"):
                raise SqlRejected(f"'{node.sql(dialect='duckdb')}' is not a dataset. Use the names from list_datasets.")
            if name in known:
                used.add(known[name])
            elif name not in cte_names:
                raise SqlRejected(f"'{node.name}' is not a dataset. Use the names from list_datasets.")
        elif isinstance(node, exp.Func):
            name = (node.name if isinstance(node, exp.Anonymous) else node.sql_name()).lower()
            if name == "query" or any(part in name for part in _FORBIDDEN_FUNCTION_PARTS):
                raise SqlRejected(f"The function {name} is not allowed.")

    if not used:
        raise SqlRejected("The SELECT must read at least one dataset from list_datasets.")
    return used
