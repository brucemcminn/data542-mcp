"""Run the Lambda handler end to end against small files, with S3 replaced by a stub."""

import gzip
import io
import json

import pytest

import lake
import lambda_handler
import server

HEADER_WEATHER = (
    "device_id,type,bucket_step_minutes,timestamp,wind_lull,wind_avg,wind_gust,wind_dir,wind_interval,pressure,"
    "temperature,humidity,lux,uv,solar_radiation,precip,precip_type,strike_distance,strike_count,battery,"
    "report_interval,local_daily_precip,precip_final,local_daily_precip_final,precip_analysis_type")
ROW = "1,obs_st,5,{ts},0.0,0.2,0.6,333,60.0,995.9,{temp},45.0,3785.0,0.31,32.0,0.0,0,{dist},0.0,2.38,5.0,0.0,0.0,0.0,1"
# Like the real file: both line endings, and the word null.
WEATHER = (HEADER_WEATHER + "\n" + ROW.format(ts=1751353200, temp=21.4, dist=0) + "\n"
           + ROW.format(ts=1751353500, temp=20.0, dist="null") + "\r\n")
FX = "date,currency,window,vol,vol_log,vol_norm,n_days,spliced,administered,vol_own\n" + "".join(
    f"{1400 + i}-01-01,USD,21,0.1,-2.3,0.6,20,0,0,0.5\n" for i in range(600))
OBJECTS = {
    "tempest/historic_data/mv/obs_5m_historical.csv": WEATHER.encode(),
    "fx/fx_vol_yearly.csv": gzip.compress(FX.encode()),
    "swing_trader/universe/raw/atr_top500_20261205.csv": b"SYMBOL\nAAA\n",
    "swing_trader/universe/raw/atr_top500_20261212.csv": b"SYMBOL\nAAA\nBBB\n",
}


class StubS3:
    def get_paginator(self, _):
        return self

    def paginate(self, Bucket, Prefix):
        yield {"Contents": [{"Key": k, "ETag": str(len(v))} for k, v in OBJECTS.items() if k.startswith(Prefix)]}

    def get_object(self, Bucket, Key):
        return {"Body": io.BytesIO(OBJECTS[Key])}


@pytest.fixture(autouse=True)
def stub(monkeypatch, tmp_path):
    monkeypatch.setattr(lake, "_client", StubS3())
    monkeypatch.setattr(lake, "CACHE_DIR", tmp_path)
    monkeypatch.setattr(lake, "_ready", {})


def http(body=None, method="POST", path="/mcp", **headers):
    return lambda_handler.handler({
        "version": "2.0", "rawPath": path, "rawQueryString": "", "isBase64Encoded": False,
        "headers": {"host": "example.lambda-url.us-west-2.on.aws", "content-type": "application/json",
                    "accept": "application/json, text/event-stream", "mcp-protocol-version": "2025-06-18", **headers},
        "requestContext": {"http": {"method": method, "path": path, "sourceIp": "127.0.0.1", "protocol": "HTTP/1.1"}},
        "body": json.dumps(body) if body else None,
    }, None)


def call(tool, path="/mcp", **arguments):
    response = http({"jsonrpc": "2.0", "id": 1, "method": "tools/call",
                     "params": {"name": tool, "arguments": arguments}}, path=path)
    assert response["statusCode"] == 200, response
    return json.loads(response["body"])["result"]


def rows(sql):
    result = call("query", sql=sql)
    assert not result.get("isError"), result
    return json.loads(result["content"][0]["text"])


def test_tools_are_listed_and_read_only():
    tools = json.loads(http({"jsonrpc": "2.0", "id": 1, "method": "tools/list"})["body"])["result"]["tools"]
    assert [t["name"] for t in tools] == ["list_datasets", "get_data_definitions", "describe_pipeline", "query"]
    assert all(t["annotations"]["readOnlyHint"] for t in tools)


def test_bare_url_works():
    assert not call("list_datasets", path="/").get("isError")


@pytest.mark.parametrize("method, path, status", [("GET", "/mcp", 405), ("DELETE", "/mcp", 405), ("POST", "/x", 404)])
def test_other_requests_end_quickly(method, path, status):
    assert http(method=method, path=path)["statusCode"] == status


def test_subscriptions_are_refused_at_once():
    """Newer clients ask for an open update stream, which would run until the Lambda timed out."""
    meta = {"io.modelcontextprotocol/protocolVersion": "2026-07-28",
            "io.modelcontextprotocol/clientInfo": {"name": "test", "version": "0"},
            "io.modelcontextprotocol/clientCapabilities": {}}
    response = http({"jsonrpc": "2.0", "id": 1, "method": "subscriptions/listen",
                     "params": {"_meta": meta, "notifications": {"toolsListChanged": True}}},
                    **{"mcp-protocol-version": "2026-07-28", "mcp-method": "subscriptions/listen"})
    assert json.loads(response["body"])["error"]["code"] == -32601


def test_every_dataset_is_documented():
    for name, ds in lake.DATASETS.items():
        answer = json.loads(call("get_data_definitions", dataset=name)["content"][0]["text"])
        assert answer["status"] in ("draft", "reviewed")
        assert answer["grain"] and answer["refresh_schedule"]
        assert all(c["type"] and c["description"] for c in answer["columns"])
        assert ds["pipeline"] in server.PIPELINES
    assert call("get_data_definitions", dataset="nope")["isError"]


def test_pipelines():
    for name in ("tempest-weather", "swing-trader", "currency-volatility"):
        answer = json.loads(call("describe_pipeline", name=name)["content"][0]["text"])
        assert {"name", "source", "steps", "s3_layers", "schedule", "power_bi"} <= set(answer)


def test_weather_quirks():
    answer = rows("SELECT observed_at_utc, observed_at_local, temperature, strike_distance FROM weather_5min ORDER BY 1")
    assert answer["rows"] == [["2025-07-01T07:00:00", "2025-07-01T00:00:00", 21.4, 0.0],
                              ["2025-07-01T07:05:00", "2025-07-01T00:05:00", 20.0, None]]


def test_repeats_keep_the_last_row(monkeypatch):
    """Within one file the later row wins, and across files the later file does."""
    monkeypatch.setitem(OBJECTS, "tempest/historic_data/mv/obs_5m_historical.csv",
                        (WEATHER + ROW.format(ts=1751353500, temp=33, dist=0) + "\n").encode())
    assert rows("SELECT timestamp, temperature FROM weather_5min ORDER BY 1")["rows"] == [
        [1751353200, 21.4], [1751353500, 33.0]]
    for start, end, temp in ((1751353200, 1751353500, 10), (1751353500, 1751353800, 11)):
        body = HEADER_WEATHER + "\n" + "".join(ROW.format(ts=ts, temp=temp, dist=0) + "\n" for ts in (start, end))
        monkeypatch.setitem(OBJECTS, f"tempest/historic_data/clean/obs_{start}_{end}.csv", body.encode())
    assert rows("SELECT timestamp, temperature FROM weather_observations ORDER BY 1")["rows"] == [
        [1751353200, 10.0], [1751353500, 11.0], [1751353800, 11.0]]


def test_overrides_apply_to_one_dataset_only():
    def described(dataset):
        answer = json.loads(call("get_data_definitions", dataset=dataset)["content"][0]["text"])
        return {c["name"]: c for c in answer["columns"]}
    gold, clean = described("weather_5min"), described("weather_observations")
    assert gold["timestamp"]["description"].startswith("Start of the 5-minute interval")
    assert clean["timestamp"]["description"].startswith("Time of the reading")
    assert gold["wind_lull"]["unit"] == clean["wind_lull"]["unit"] == "m/s"


def test_gzip_and_row_cap():
    answer = rows("SELECT date, window_days FROM fx_vol_yearly")
    assert answer["row_count"] == 500 and answer["truncated"] is True


def test_files_are_stacked_by_date():
    answer = rows("SELECT universe_date, count(*) FROM swing_universe_top500 GROUP BY 1 ORDER BY 1")
    assert answer["rows"] == [["2026-12-05", 1], ["2026-12-12", 2]]


def test_changed_file_is_picked_up(monkeypatch):
    sql = "SELECT count(*) FROM weather_5min"
    assert rows(sql)["rows"] == [[2]]
    monkeypatch.setitem(OBJECTS, "tempest/historic_data/mv/obs_5m_historical.csv",
                        (WEATHER + ROW.format(ts=1751353800, temp=19, dist=0) + "\r\n").encode())
    assert rows(sql)["rows"] == [[2]]
    monkeypatch.setattr(lake, "RECHECK_SECONDS", 0)
    assert rows(sql)["rows"] == [[3]]


def test_bad_sql_is_a_tool_error_not_a_crash():
    for sql in ("DROP VIEW weather_5min", "SELECT nope FROM weather_5min"):
        assert call("query", sql=sql)["isError"]


def test_connection_is_locked(tmp_path):
    """Even without the parser, the connection cannot reach files or change settings."""
    secret = tmp_path / "secret.csv"
    secret.write_text("a\n1\n")
    con = lake._locked_connection({"weather_5min": lake.ensure_local("weather_5min")})
    assert con.execute("SELECT count(*) FROM weather_5min").fetchone()[0] == 2
    for sql in (f"SELECT * FROM read_csv('{secret}')", "SET enable_external_access=true", "SET memory_limit='9GB'",
                f"COPY weather_5min TO '{tmp_path}/out.csv'", "SELECT * FROM read_csv('https://example.com/a.csv')"):
        with pytest.raises(lake.duckdb.Error):
            con.execute(sql)


def test_slow_query_is_stopped(monkeypatch):
    monkeypatch.setattr(lake, "QUERY_SECONDS", 1)
    result = call("query", sql="SELECT sum(a.vol * b.vol * c.vol * d.vol) FROM fx_vol_yearly a, fx_vol_yearly b, "
                               "fx_vol_yearly c, fx_vol_yearly d")
    assert result["isError"] and "too long" in result["content"][0]["text"]


def test_missing_data_counts_as_a_lambda_error():
    with pytest.raises(RuntimeError):
        call("query", sql="SELECT * FROM fx_map_weekly")
