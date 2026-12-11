"""Storage and SQL entry points shared by the local and AWS lakehouse."""
from __future__ import annotations

import os
import re
import time
from datetime import date
from typing import Any


def load_settings(path: os.PathLike[str]) -> None:
    """Read lakehouse settings without importing AWS credentials from .env."""
    try:
        from dotenv import dotenv_values
    except ImportError:
        return
    values = dotenv_values(path)
    for name in ("APP_ENV", "LAKEHOUSE_BUCKET", "ATHENA_WORKGROUP", "TRINO_ENDPOINT"):
        if values.get(name):
            os.environ.setdefault(name, values[name])


def engine() -> str:
    mode = os.environ.get("APP_ENV", "local")
    if mode not in {"local", "aws"}:
        raise ValueError("APP_ENV must be local or aws")
    return "athena" if mode == "aws" else "trino"


def storage_client(*, local_endpoint: str | None = None) -> Any:
    import boto3
    from botocore.config import Config

    if local_endpoint is None:
        # Ignore emulator endpoint variables even when the AWS CLI workflow
        # is launched from a shell previously used for local tests.
        return boto3.client("s3", config=Config(ignore_configured_endpoint_urls=True))
    return boto3.client(
        "s3",
        endpoint_url=local_endpoint,
        aws_access_key_id=os.environ.get("MINIO_ACCESS_KEY", "admin"),
        aws_secret_access_key=os.environ.get("MINIO_SECRET_KEY", "password123"),
        config=Config(s3={"addressing_style": "path"}),
        region_name="us-east-1",
    )


def render_sql(sql: str, target: str, day: str | None = None) -> str:
    if day is not None:
        day = date.fromisoformat(day).isoformat()
        sql = sql.replace("WHERE 1 = 1", f"WHERE o.created_date = DATE '{day}'", 1)
    sql = sql.replace("/* created_date_filter */", f"WHERE created_date = DATE '{day}'" if day else "")
    sql = "\n".join(line for line in sql.splitlines() if not line.strip().startswith("--"))
    if target == "athena":
        sql = re.sub(r"\biceberg\.(ghn_analytics|bronze_staging)\.", r"\1.", sql)
        sql = re.sub(r"\bcurrent_timestamp\b", "CAST(current_timestamp AT TIME ZONE 'UTC' AS timestamp)", sql)
    elif target != "trino":
        raise ValueError(f"Unsupported SQL engine: {target}")
    return sql.strip().rstrip(";")


def athena_client() -> Any:
    import boto3
    from botocore.config import Config

    return boto3.client("athena", config=Config(ignore_configured_endpoint_urls=True))


def run_athena(sql: str, *, client: Any, workgroup: str, database: str, timeout: int = 240) -> str:
    query_id = client.start_query_execution(
        QueryString=sql,
        QueryExecutionContext={"Database": database},
        WorkGroup=workgroup,
    )["QueryExecutionId"]
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        status = client.get_query_execution(QueryExecutionId=query_id)["QueryExecution"]["Status"]
        if status["State"] == "SUCCEEDED":
            return str(query_id)
        if status["State"] in {"FAILED", "CANCELLED"}:
            raise RuntimeError(f"Athena query {query_id}: {status.get('StateChangeReason', status['State'])}")
        time.sleep(1)
    client.stop_query_execution(QueryExecutionId=query_id)
    raise TimeoutError(f"Athena query {query_id} exceeded {timeout}s")


def execute_sql(sql: str, *, database: str = "ghn_analytics") -> list[list[Any]]:
    target = engine()
    sql = render_sql(sql, target)
    if target == "trino":
        from shared.trino_client import execute_sql as run_trino

        return run_trino(sql)
    client = athena_client()
    query_id = run_athena(
        sql, client=client, workgroup=os.environ.get("ATHENA_WORKGROUP", "ghn-analytics"), database=database,
    )
    if not re.match(r"(SELECT|SHOW|DESCRIBE|EXPLAIN|WITH)\b", sql, re.IGNORECASE):
        return []
    rows = []
    for page in client.get_paginator("get_query_results").paginate(QueryExecutionId=query_id):
        rows.extend(
            [column.get("VarCharValue") for column in row["Data"]]
            for row in page["ResultSet"]["Rows"]
        )
    return rows[1:]
