# data542 MCP server

A hosted, read-only [MCP](https://modelcontextprotocol.io) server for the data behind [data542.com](https://data542.com). It lets Claude look up what data the site holds, read the definitions, run SQL on it, and explain how each pipeline is built.

The data covers three projects:

- **Tempest weather:** readings from a weather station near Bellingham since May 2023.
- **Swing trader:** weekly rankings of volatile NASDAQ stocks and the long setups found in them each weekday.
- **Currency volatility:** how turbulent about forty currencies have been since 1999, by day, week, month, and year.

## Connect

The endpoint is a public URL with no login.

```
https://rgwz35wshk36t2ljeck6meil2u0kbjor.lambda-url.us-west-2.on.aws/mcp
```

**Claude Code**

```bash
claude mcp add --transport http data542 https://rgwz35wshk36t2ljeck6meil2u0kbjor.lambda-url.us-west-2.on.aws/mcp
```

**Claude Desktop**

Open Settings, then Connectors, choose **Add custom connector**, and paste the URL. Leave the sign-in fields empty.

**Claude Messages API**

The server works with the [MCP connector](https://platform.claude.com/docs/en/agents-and-tools/mcp-connector). List it in `mcp_servers` with type `url`, and add a matching `mcp_toolset` entry to `tools`.

## Tools

| Tool | What it does |
| --- | --- |
| `list_datasets()` | Lists every dataset with a one-line description. |
| `get_data_definitions(dataset)` | Returns the columns, types, units, grain, refresh schedule, and known quirks of one dataset. |
| `query(sql)` | Runs one SELECT in DuckDB SQL and returns up to 500 rows. |
| `describe_pipeline(name)` | Explains how `tempest-weather`, `swing-trader`, or `currency-volatility` is built, from source to S3 to Power BI. |

Some things to ask:

- What was the hottest day at the station each summer?
- Which currencies were most turbulent in March 2020, compared with their own history?
- Which stocks has the scanner flagged most often?
- How does the weather data get from the station to Power BI?

The swing trader data is a record of what a set of rules found. It is not investment advice.

## How it works

The server is a Python app on AWS Lambda, built with the MCP Python SDK and reached through a Lambda Function URL. It uses the Streamable HTTP transport and keeps no state between requests.

The data stays in S3 as CSV. When a query names a dataset, the server downloads the files behind it, keeps a local Parquet copy, and runs the SQL there. It looks for new files every five minutes.

`query` is limited in several ways:

1. A SQL parser (sqlglot) checks that the text is one SELECT that reads only the listed datasets. DuckDB's own parser then checks it again.
2. The DuckDB connection has file and network access turned off, and its settings are locked before the SQL runs.
3. Queries stop after 24 seconds, and results stop at 500 rows or about 1 MB.
4. The Lambda's role can list and read the `data542-lake` bucket and write its own logs, and nothing else.

## Files

| File | What is in it |
| --- | --- |
| `server.py` | The four tools. |
| `lake.py` | Reading S3, the local copies, and running queries. |
| `sql_guard.py` | The check that SQL is a single SELECT on the listed datasets. |
| `lambda_handler.py` | The Lambda entry point. |
| `data_definitions.yaml` | The data definitions. The server builds its views from this file. Its `status` line says whether the text is a draft or reviewed. |
| `pipelines/` | The pipeline descriptions, one file each. |
| `deploy/` | The deploy script and the IAM policies. |
| `tests/` | Tests that run without AWS. |

## Run it locally

You need AWS credentials that can read the bucket.

```bash
python3 -m venv .venv
.venv/bin/pip install -r requirements-dev.txt
.venv/bin/python -m pytest
AWS_PROFILE=claude-agent .venv/bin/python server.py
```

The local endpoint is `http://127.0.0.1:8000/mcp`.

## Deploy

One-time setup in the AWS Console:

1. Create a role named `data542-mcp-lambda` that Lambda can assume (`deploy/iam/lambda-trust-policy.json`), with `deploy/iam/lambda-role-policy.json` as an inline policy and the AWS managed policy `AWSLambdaBasicExecutionRole` for logs.
2. Add the statements in `deploy/iam/deployer-statements.json` to the policy of the user that deploys.
3. If the account's Lambda concurrency limit is 10, ask for an increase in Service Quotas. AWS will not reserve concurrency for one function unless enough is left for the others.

Then, with Docker running:

```bash
./deploy/deploy.sh
```

If AWS refuses the reserved concurrency, the script stops before it creates the public URL. To deploy anyway while an increase is pending, run `ALLOW_NO_RESERVATION=1 ./deploy/deploy.sh`, and run the script again once the increase is approved.

The script builds the image, pushes it to ECR, and creates or updates the function. It also sets a reserved concurrency of 5, so the server handles up to five calls at once, and creates two alarms that notify the `data542-alerts` SNS topic:

- `data542-mcp-errors` fires on any Lambda error. A bad query is not an error, but unreadable data is.
- `data542-mcp-high-usage` fires when the function runs for more than 10 minutes in an hour.

Logs are in the CloudWatch log group `/aws/lambda/data542-mcp`.
