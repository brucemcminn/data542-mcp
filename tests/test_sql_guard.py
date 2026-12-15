import pytest

from sql_guard import SqlRejected, check_sql

VIEWS = ["weather_5min", "fx_vol_daily", "fx_currency_map"]


@pytest.mark.parametrize("sql, used", [
    ("SELECT count(*) FROM weather_5min", {"weather_5min"}),
    ("select * from WEATHER_5MIN limit 5;", {"weather_5min"}),
    ("WITH d AS (SELECT * FROM fx_vol_daily) SELECT * FROM d JOIN fx_currency_map USING (currency)",
     {"fx_vol_daily", "fx_currency_map"}),
    ("SELECT currency FROM fx_vol_daily UNION SELECT currency FROM fx_currency_map", {"fx_vol_daily", "fx_currency_map"}),
    ("SELECT *, row_number() OVER (PARTITION BY currency ORDER BY date) FROM fx_vol_daily", {"fx_vol_daily"}),
    ("SELECT ';' AS s, date_trunc('month', observed_at_local) FROM weather_5min -- a comment", {"weather_5min"}),
    ("SELECT max(temperature) FILTER (WHERE humidity > 0) FROM weather_5min", {"weather_5min"}),
])
def test_allowed(sql, used):
    assert check_sql(sql, VIEWS) == used


@pytest.mark.parametrize("sql", [
    "",
    "not sql at all (",
    "SELECT 1",
    "SELECT * FROM weather_5min; SELECT * FROM weather_5min",
    "SELECT * FROM weather_5min; DROP VIEW weather_5min",
    "DROP VIEW weather_5min",
    "INSERT INTO weather_5min VALUES (1)",
    "UPDATE weather_5min SET temperature = 0",
    "DELETE FROM weather_5min",
    "CREATE TABLE x AS SELECT * FROM weather_5min",
    "COPY weather_5min TO 'x.csv'",
    "COPY (SELECT * FROM weather_5min) TO 's3://data542-lake/x.csv'",
    "ATTACH 'x.db'",
    "INSTALL httpfs",
    "LOAD httpfs",
    "SET enable_external_access = true",
    "PRAGMA database_list",
    "DESCRIBE weather_5min",
    "EXPLAIN SELECT * FROM weather_5min",
    "SUMMARIZE weather_5min",
    "SHOW TABLES",
    "CALL pragma_version()",
    "SELECT * FROM other_table",
    "SELECT * FROM main.weather_5min",
    "SELECT * FROM information_schema.tables",
    "SELECT * FROM duckdb_settings()",
    "SELECT * FROM read_csv('/etc/passwd')",
    "SELECT * FROM '/etc/passwd'",
    "SELECT * FROM 's3://data542-lake/tempest/control/last_run.txt'",
    "SELECT * FROM glob('/tmp/*')",
    "SELECT * FROM weather_5min, read_text('/etc/passwd')",
    "SELECT (SELECT content FROM read_text('/etc/passwd')) FROM weather_5min",
    "WITH x AS (SELECT * FROM read_parquet('a')) SELECT * FROM x, weather_5min",
    "SELECT * FROM query('SELECT 1'), weather_5min",
    "SELECT * FROM query_table('weather_5min')",
    "SELECT current_setting('s3_secret_access_key') FROM weather_5min",
    "SELECT getenv('AWS_SECRET_ACCESS_KEY') FROM weather_5min",
    "SELECT * FROM weather_5min WHERE 1 = 1 " + " " * 10_000,
])
def test_rejected(sql):
    with pytest.raises(SqlRejected):
        check_sql(sql, VIEWS)
