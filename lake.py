"""Read the S3 lake and run checked SQL over it.

How a query runs:
  1. The CSV files behind each dataset it names are downloaded from S3 with GET
     requests and saved as a local Parquet copy. The copy is reused until the S3
     files change (checked at most every five minutes).
  2. A fresh in-memory DuckDB connection gets one view per dataset, then file and
     network access are switched off and the settings are locked.
  3. Only then does the caller's SQL run.

This module only ever lists and reads S3 objects.
"""

from __future__ import annotations

import datetime as dt
import decimal
import fnmatch
import hashlib
import json
import math
import os
import shutil
import tempfile
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from typing import Any

import duckdb
import yaml

from sql_guard import SqlRejected, check_sql

HERE = Path(__file__).resolve().parent
BUCKET = os.environ.get("DATA542_BUCKET", "data542-lake")
REGION = os.environ.get("DATA542_REGION", "us-west-2")
CACHE_DIR = Path(os.environ.get("DATA542_CACHE_DIR", Path(tempfile.gettempdir()) / "data542-cache"))
MEMORY_LIMIT = os.environ.get("DATA542_DUCKDB_MEMORY", "600MB")

ROW_CAP = 500
MAX_RESULT_CHARS = 1_000_000
QUERY_SECONDS = 24            # load plus query; the Lambda itself stops at 30
RECHECK_SECONDS = 300


class LakeError(RuntimeError):
    """S3 could not be read, or a file no longer matches its definition."""


class QueryError(ValueError):
    """The caller's SQL is valid but failed, or took too long."""


# --- definitions -----------------------------------------------------------

def _shared_columns(shared: dict[str, list[dict[str, Any]]], entry: dict[str, Any]) -> list[dict[str, Any]]:
    """A shared column group, with any per-dataset overrides applied to copies."""
    group = shared[entry["use"]]
    overrides = entry.get("overrides", {})
    unknown = set(overrides) - {col["name"] for col in group}
    if unknown:
        raise ValueError(f"Overrides for columns not in {entry['use']}: {', '.join(sorted(unknown))}")
    return [{**col, **overrides.get(col["name"], {})} for col in group]


def load_definitions(path: Path = HERE / "data_definitions.yaml") -> dict[str, dict[str, Any]]:
    doc = yaml.safe_load(path.read_text(encoding="utf-8"))
    shared = doc.get("shared_columns", {})
    datasets = doc["datasets"]
    for ds in datasets.values():
        columns: list[dict[str, Any]] = []
        for col in ds["columns"]:
            columns.extend(_shared_columns(shared, col) if "use" in col else [col])
        ds["columns"] = columns
        dedupe = ds.get("dedupe")
        if dedupe and (dedupe["keep"] != "last" or dedupe["key"] not in {c["name"] for c in columns}):
            raise ValueError(f"Bad dedupe setting: {dedupe}")
        ds["status"] = doc["status"]
    return datasets


DATASETS = load_definitions()


def _literal(text: str) -> str:
    return "'" + text.replace("'", "''") + "'"


def _select_list(columns: list[dict[str, Any]]) -> str:
    """Every column is read as text, then cast to its documented type."""
    parts = []
    for col in columns:
        expr = col.get("expr") or '"' + col.get("source", col["name"]) + '"'
        if col["type"] == "INTEGER":      # some files write whole numbers as 5.0
            expr = f"CAST({expr} AS DOUBLE)"
        parts.append(f'CAST({expr} AS {col["type"]}) AS "{col["name"]}"')
    return ",\n  ".join(parts)


# --- S3 to local Parquet ---------------------------------------------------

_lock = threading.Lock()
_ready: dict[str, tuple[float, str, Path]] = {}      # dataset -> (checked at, signature, parquet)
_client = None


def _s3():
    global _client
    if _client is None:
        import boto3
        from botocore.config import Config

        _client = boto3.client("s3", region_name=REGION, config=Config(
            max_pool_connections=32, connect_timeout=3, read_timeout=10, retries={"max_attempts": 3}))
    return _client


def _list_objects(source: dict[str, Any]) -> list[tuple[str, str]]:
    """(key, etag) for every object behind a dataset, in key order."""
    pattern = source["key"]
    prefix = pattern.split("*", 1)[0]
    found = []
    for page in _s3().get_paginator("list_objects_v2").paginate(Bucket=BUCKET, Prefix=prefix):
        for obj in page.get("Contents", []):
            if fnmatch.fnmatchcase(obj["Key"], pattern):
                found.append((obj["Key"], obj["ETag"]))
    if not found:
        raise LakeError(f"No files match {pattern}")
    return sorted(found)


def _build_parquet(name: str, objects: list[tuple[str, str]], target: Path) -> None:
    ds = DATASETS[name]
    source = ds["source"]
    work = Path(tempfile.mkdtemp(dir=CACHE_DIR))
    try:
        def fetch(key: str) -> str:
            path = work / key.rsplit("/", 1)[-1]
            path.write_bytes(_s3().get_object(Bucket=BUCKET, Key=key)["Body"].read())
            return str(path)

        with ThreadPoolExecutor(max_workers=24) as pool:
            files = list(pool.map(fetch, [key for key, _ in objects]))

        con = duckdb.connect(":memory:")
        try:
            con.execute(f"SET memory_limit='{MEMORY_LIMIT}'")
            dedupe = ds.get("dedupe")
            # Removing repeats depends on file order. Nothing else does.
            con.execute(f"SET preserve_insertion_order={'true' if dedupe else 'false'}")
            # strict_mode is off because the gold weather file mixes line endings.
            # The files also write missing values as the word null.
            reader = (
                f"read_csv([{', '.join(map(_literal, files))}], all_varchar=true, header=true, delim=',', "
                f"quote='\"', escape='\"', strict_mode=false, nullstr=['', 'null'], "
                f"compression={_literal(source.get('compression', 'none'))}, filename=true)"
            )
            partial = target.with_suffix(".partial")
            select = f"SELECT\n  {_select_list(ds['columns'])}\nFROM {reader}"
            if dedupe:
                select = (f"SELECT * EXCLUDE (_row) FROM (SELECT *, row_number() OVER () AS _row FROM ({select})) "
                          f"QUALIFY row_number() OVER (PARTITION BY \"{dedupe['key']}\" ORDER BY _row DESC) = 1")
            con.execute(f"COPY ({select}) "
                        f"TO {_literal(str(partial))} (FORMAT parquet)")
            partial.rename(target)
        finally:
            con.close()
    finally:
        shutil.rmtree(work, ignore_errors=True)


def ensure_local(name: str) -> Path:
    """Return an up-to-date Parquet copy of one dataset."""
    with _lock:
        now = time.monotonic()
        known = _ready.get(name)
        if known and now - known[0] < RECHECK_SECONDS:
            return known[2]
        try:
            objects = _list_objects(DATASETS[name]["source"])
            signature = hashlib.sha256(json.dumps(objects).encode()).hexdigest()[:16]
            if known and known[1] == signature:
                path = known[2]
            else:
                CACHE_DIR.mkdir(parents=True, exist_ok=True)
                path = CACHE_DIR / f"{name}-{signature}.parquet"
                if not path.exists():
                    _build_parquet(name, objects, path)
                if known:
                    known[2].unlink(missing_ok=True)
        except LakeError:
            raise
        except Exception as exc:
            raise LakeError(f"Could not load {name}: {type(exc).__name__}: {exc}") from exc
        _ready[name] = (now, signature, path)
        return path


# --- running SQL -----------------------------------------------------------

def _locked_connection(paths: dict[str, Path]) -> duckdb.DuckDBPyConnection:
    con = duckdb.connect(":memory:")
    con.execute(f"SET memory_limit='{MEMORY_LIMIT}'")
    con.execute("SET max_temp_directory_size='0B'")
    con.execute("SET TimeZone='UTC'")
    con.execute(f"SET allowed_paths=[{', '.join(_literal(str(p)) for p in paths.values())}]")
    for name, path in paths.items():
        con.execute(f'CREATE VIEW "{name}" AS SELECT * FROM read_parquet({_literal(str(path))})')
    con.execute("SET enable_external_access=false")
    con.execute("SET lock_configuration=true")
    return con


def _plain(value: Any) -> Any:
    """Turn a DuckDB value into something JSON can hold."""
    if value is None or isinstance(value, (bool, int, str)):
        return value
    if isinstance(value, float):
        return value if math.isfinite(value) else None
    if isinstance(value, decimal.Decimal):
        return float(value)
    if isinstance(value, (dt.datetime, dt.date, dt.time)):
        return value.isoformat()
    if isinstance(value, (list, tuple)):
        return [_plain(v) for v in value]
    if isinstance(value, dict):
        return {str(k): _plain(v) for k, v in value.items()}
    return str(value)


def run_query(sql: str) -> dict[str, Any]:
    """Check the SQL, load what it needs, and run it. At most ROW_CAP rows come back."""
    deadline = time.monotonic() + QUERY_SECONDS
    used = check_sql(sql, DATASETS)
    con = _locked_connection({name: ensure_local(name) for name in sorted(used)})
    timer = None
    try:
        # DuckDB's own parser has to agree with sqlglot about what this is.
        statements = con.extract_statements(sql)
        if len(statements) != 1 or statements[0].type != duckdb.StatementType.SELECT:
            raise SqlRejected("Only a single SELECT statement is allowed.")
        if not {t.lower() for t in con.get_table_names(sql)} <= {u.lower() for u in used}:
            raise SqlRejected("Only the datasets from list_datasets can be read.")

        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise QueryError("The data took too long to load. Try again in a moment.")
        timer = threading.Timer(remaining, con.interrupt)
        timer.start()
        cursor = con.execute(sql)
        columns = [d[0] for d in cursor.description]
        fetched = cursor.fetchmany(ROW_CAP + 1)
    except duckdb.InterruptException as exc:
        raise QueryError("The query ran too long and was stopped. Filter or aggregate more.") from exc
    except duckdb.OutOfMemoryException as exc:
        raise QueryError("The query needed too much memory. Filter or aggregate more.") from exc
    except duckdb.Error as exc:
        raise QueryError(str(exc)[:1000]) from exc
    finally:
        if timer:
            timer.cancel()
        con.close()

    truncated = len(fetched) > ROW_CAP
    rows: list[list[Any]] = []
    size = 0
    for record in fetched[:ROW_CAP]:
        row = [_plain(v) for v in record]
        size += len(json.dumps(row))
        if size > MAX_RESULT_CHARS:
            truncated = True
            break
        rows.append(row)
    return {"columns": columns, "rows": rows, "row_count": len(rows), "truncated": truncated}
