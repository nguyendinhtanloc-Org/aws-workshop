#!/usr/bin/env python3
"""Validate the local Docker/LocalStack/MinIO/Trino test environment."""
from __future__ import annotations

import json
import os
import sys
from pathlib import Path
from urllib.request import urlopen

try:
    from dotenv import load_dotenv
except ImportError:  # pragma: no cover - optional for direct shell use
    load_dotenv = None

try:
    import boto3
    from botocore.config import Config
except ImportError:
    boto3 = None
    Config = None

REGION = "ap-southeast-1"
ROOT = Path(__file__).resolve().parents[1]


def env(name: str, default: str) -> str:
    return os.environ.get(name, default).strip()


def check_http(name: str, url: str) -> tuple[bool, str]:
    try:
        with urlopen(url, timeout=5) as response:
            return True, f"HTTP {response.status}"
    except Exception as exc:
        return False, f"{type(exc).__name__}: {exc}"


def localstack_client(service: str):
    assert boto3 is not None
    return boto3.client(
        service,
        endpoint_url=env("LOCALSTACK_ENDPOINT", "http://localhost:4566"),
        region_name=REGION,
        aws_access_key_id="test",
        aws_secret_access_key="test",
    )


def minio_client():
    assert boto3 is not None and Config is not None
    return boto3.client(
        "s3",
        endpoint_url=env("MINIO_ENDPOINT", "http://localhost:9000"),
        region_name=REGION,
        aws_access_key_id=env("MINIO_ACCESS_KEY", "admin"),
        aws_secret_access_key=env("MINIO_SECRET_KEY", "password123"),
        config=Config(s3={"addressing_style": "path"}),
    )


def trino_query(sql: str) -> list[list[object]]:
    import requests

    response = requests.post(
        env("TRINO_ENDPOINT", "http://localhost:8080") + "/v1/statement",
        data=sql.encode(),
        headers={"X-Trino-User": "local-validator"},
        timeout=10,
    )
    response.raise_for_status()
    result = response.json()
    rows: list[list[object]] = []
    while True:
        if "error" in result:
            raise RuntimeError(result["error"].get("message", result["error"]))
        rows.extend(result.get("data", []))
        next_uri = result.get("nextUri")
        if not next_uri:
            return rows
        result = requests.get(next_uri, timeout=10).json()


def main() -> int:
    if load_dotenv is not None:
        load_dotenv(ROOT / ".env")
    if boto3 is None:
        print("[FAIL] boto3 is required; activate the project virtualenv")
        return 1

    checks: list[tuple[str, bool, str]] = []
    for name, url in (
        ("LocalStack health", env("LOCALSTACK_ENDPOINT", "http://localhost:4566") + "/_localstack/health"),
        ("MinIO health", env("MINIO_ENDPOINT", "http://localhost:9000") + "/minio/health/live"),
        ("Iceberg REST", "http://localhost:8181/v1/config"),
        ("Trino health", env("TRINO_ENDPOINT", "http://localhost:8080") + "/v1/info"),
    ):
        ok, detail = check_http(name, url)
        checks.append((name, ok, detail))

    try:
        s3 = localstack_client("s3")
        s3.head_bucket(Bucket=env("LOCAL_RAW_BUCKET_NAME", "ghn-analytics-local-raw"))
        checks.append(("LocalStack raw bucket", True, "present"))
    except Exception as exc:
        checks.append(("LocalStack raw bucket", False, f"{type(exc).__name__}: {exc}"))

    for name, resource, action in (
        ("DynamoDB orders", "LOCAL_ORDERS_TABLE_NAME", "describe_table"),
        ("DynamoDB watchlist", "LOCAL_WATCHLIST_TABLE_NAME", "describe_table"),
        ("DynamoDB state", "LOCAL_STATE_TABLE_NAME", "describe_table"),
    ):
        try:
            getattr(localstack_client("dynamodb"), action)(
                TableName=env(resource, {
                    "LOCAL_ORDERS_TABLE_NAME": "ghn-analytics-local-orders",
                    "LOCAL_WATCHLIST_TABLE_NAME": "ghn-analytics-local-watchlist",
                    "LOCAL_STATE_TABLE_NAME": "ghn-analytics-local-state",
                }[resource])
            )
            checks.append((name, True, "present"))
        except Exception as exc:
            checks.append((name, False, f"{type(exc).__name__}: {exc}"))

    try:
        sqs = localstack_client("sqs")
        for key, default in (("LOCAL_DLQ_NAME", "ghn-analytics-local-dlq"), ("LOCAL_WEBHOOK_QUEUE_NAME", "ghn-analytics-local-webhook.fifo")):
            sqs.get_queue_url(QueueName=env(key, default))
        checks.append(("LocalStack SQS queues", True, "FIFO and DLQ present"))
    except Exception as exc:
        checks.append(("LocalStack SQS queues", False, f"{type(exc).__name__}: {exc}"))

    try:
        minio = minio_client()
        buckets = {item["Name"] for item in minio.list_buckets().get("Buckets", [])}
        required = {"warehouse", env("MINIO_BRONZE_BUCKET", "warehouse")}
        missing = required - buckets
        checks.append(("MinIO buckets", not missing, "present" if not missing else f"missing: {sorted(missing)}"))
    except Exception as exc:
        checks.append(("MinIO buckets", False, f"{type(exc).__name__}: {exc}"))

    try:
        catalogs = {row[0] for row in trino_query("SHOW CATALOGS")}
        checks.append(("Trino iceberg catalog", "iceberg" in catalogs, json.dumps(sorted(catalogs))))
        schemas = {row[0] for row in trino_query("SHOW SCHEMAS FROM iceberg")}
        if "bronze_staging" in schemas:
            checks.append(("Trino bronze_staging schema", True, "present"))
        else:
            print("[INFO] Trino bronze_staging schema is not initialized; run the Lakehouse DDL/bootstrap separately.")
    except Exception as exc:
        checks.append(("Trino catalog/schema", False, f"{type(exc).__name__}: {exc}"))

    failures = 0
    print("=== Local environment validation ===")
    for name, ok, detail in checks:
        print(f"[{('PASS' if ok else 'FAIL')}] {name}: {detail}")
        failures += not ok
    print("Environment is ready." if not failures else f"Environment has {failures} failing check(s).")
    return int(bool(failures))


if __name__ == "__main__":
    sys.exit(main())
