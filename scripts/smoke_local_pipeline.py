#!/usr/bin/env python3
"""Run a repeatable local webhook -> processor -> Bronze smoke test."""
from __future__ import annotations

import argparse
import json
import os
import re
import subprocess
import sys
import time
from pathlib import Path

import boto3
from botocore.config import Config

ROOT = Path(__file__).resolve().parents[1]
REGION = "ap-southeast-1"


def client(service: str):
    endpoint = os.environ.get("LOCALSTACK_ENDPOINT", "http://localhost:4566")
    return boto3.client(service, endpoint_url=endpoint, region_name=REGION, aws_access_key_id="test", aws_secret_access_key="test")


def resource(service: str):
    endpoint = os.environ.get("LOCALSTACK_ENDPOINT", "http://localhost:4566")
    return boto3.resource(service, endpoint_url=endpoint, region_name=REGION, aws_access_key_id="test", aws_secret_access_key="test")


def check(name: str, condition: bool, detail: str = "") -> bool:
    print(f"[{'PASS' if condition else 'FAIL'}] {name}{': ' + detail if detail else ''}")
    return condition


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--status", choices=("ready_to_pick", "picking", "delivering", "delivered"), default="delivering")
    parser.add_argument("--minio", action="store_true", help="also require MinIO/Iceberg Bronze verification")
    args = parser.parse_args()

    env = os.environ.copy()
    env["PYTHONPATH"] = str(ROOT / "scripts") + os.pathsep + str(ROOT / "src" / "lambda" / "ingestor") + os.pathsep + env.get("PYTHONPATH", "")
    validate = subprocess.run([sys.executable, str(ROOT / "scripts" / "validate_local_env.py")], env=env, text=True, capture_output=True)
    if validate.returncode != 0:
        print(validate.stdout, end="")
        print(validate.stderr, end="", file=sys.stderr)
        return validate.returncode
    print("[PASS] Local environment preflight")

    demo = subprocess.run([sys.executable, str(ROOT / "scripts" / "demo_webhook.py"), "--status", args.status], env=env, text=True, capture_output=True)
    print(demo.stdout, end="")
    if demo.returncode != 0:
        print(demo.stderr, end="", file=sys.stderr)
        return demo.returncode
    match = re.search(r"Ma don mau: (\S+)", demo.stdout)
    if not match:
        print("[FAIL] Demo did not report an order code")
        return 1
    code = match.group(1)
    endpoint = os.environ.get("LOCALSTACK_ENDPOINT", "http://localhost:4566")
    ddb = resource("dynamodb")
    table_name = os.environ.get("LOCAL_ORDERS_TABLE_NAME", "ghn-analytics-local-orders")
    orders = ddb.Table(table_name)
    queue_name = os.environ.get("LOCAL_WEBHOOK_QUEUE_NAME", "ghn-analytics-local-webhook.fifo")
    sqs = client("sqs")
    queue_url = sqs.get_queue_url(QueueName=queue_name)["QueueUrl"]

    os.environ.update({
        "AWS_ENDPOINT_URL": endpoint,
        "AWS_DEFAULT_REGION": REGION,
        "AWS_ACCESS_KEY_ID": "test",
        "AWS_SECRET_ACCESS_KEY": "test",
        "ORDERS_TABLE_NAME": table_name,
        "DLQ_URL": "",
    })
    if args.minio:
        os.environ.setdefault("MINIO_ENDPOINT", "http://localhost:9000")
        os.environ.setdefault("MINIO_ACCESS_KEY", "admin")
        os.environ.setdefault("MINIO_SECRET_KEY", "password123")
        os.environ.setdefault("MINIO_BRONZE_BUCKET", "warehouse")
        os.environ.setdefault("TRINO_ENDPOINT", "http://localhost:8080")

    ok = True
    from run_processor_local import consume_one
    sys.path.insert(0, str(ROOT / "src"))
    sys.path.insert(0, str(ROOT / "src" / "lambda" / "processor"))
    import handler as processor
    processor.ORDERS_TABLE = table_name
    processor._clients["table"] = orders
    processor._clients["sqs"] = sqs
    processed = consume_one(sqs, queue_url, processor.lambda_handler, wait=2)
    ok &= check("Processor consumed SQS message", processed, code)

    found = [x for x in orders.scan().get("Items", []) if x.get("order_code") == code]
    ok &= check("DynamoDB order written", bool(found), code)
    if found:
        duplicate_stats = processor.lambda_handler({"Records": [{
            "eventSource": "aws:sqs",
            "messageId": f"smoke-duplicate-{code}",
            "attributes": {"SentTimestamp": str(int(time.time() * 1000))},
            "body": json.dumps({
                "order_code": code,
                "status": args.status,
                "created_at": found[0]["created_at"],
                "updated_at": found[0]["updated_at"],
            }),
            "messageAttributes": {
                "source": {"stringValue": "ghn_webhook"},
                "ingest_time": {"stringValue": found[0]["ingested_at"]},
            },
        }]}, None)
        ok &= check("Duplicate replay detected", duplicate_stats.get("duplicates") == 1, str(duplicate_stats))
    else:
        ok &= check("Duplicate replay detected", False, "skipped because order was not written")

    if args.minio:
        bronze = os.environ["MINIO_BRONZE_BUCKET"]
        s3 = boto3.client(
            "s3",
            endpoint_url=os.environ["MINIO_ENDPOINT"],
            aws_access_key_id=os.environ["MINIO_ACCESS_KEY"],
            aws_secret_access_key=os.environ["MINIO_SECRET_KEY"],
            region_name="us-east-1",
            config=Config(s3={"addressing_style": "path"}),
        )
        keys = [
            x["Key"]
            for x in s3.list_objects_v2(Bucket=bronze, Prefix="bronze_staging/raw/").get(
                "Contents", []
            )
        ]
        ok &= check("MinIO Bronze raw object", bool(keys), f"s3://{bronze}/bronze_staging/raw/")

    print(f"Smoke test {'PASSED' if ok else 'FAILED'} for order {code}")
    return 0 if ok else 1


if __name__ == "__main__":
    raise SystemExit(main())
