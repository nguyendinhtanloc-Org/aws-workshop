"""Consume one message from a LocalStack SQS queue and invoke a handler."""
from __future__ import annotations

import argparse
import os
import sys
from collections.abc import Callable
from pathlib import Path
from typing import Any

import boto3

REGION = "ap-southeast-1"
ROOT = Path(__file__).resolve().parents[1]


def consume_one(
    sqs: Any,
    queue_url: str,
    handler: Callable[[dict[str, Any], Any], dict[str, Any]],
    *,
    wait: int = 2,
) -> bool:
    """Invoke ``handler`` once and delete the message only after success."""
    response = sqs.receive_message(
        QueueUrl=queue_url,
        MaxNumberOfMessages=1,
        WaitTimeSeconds=wait,
        VisibilityTimeout=30,
        MessageAttributeNames=["All"],
        AttributeNames=["All"],
    )
    messages = response.get("Messages", [])
    if not messages:
        return False
    message = messages[0]
    event = {
        "Records": [{
            "eventSource": "aws:sqs",
            "messageId": message["MessageId"],
            "receiptHandle": message["ReceiptHandle"],
            "body": message["Body"],
            "attributes": message.get("Attributes", {}),
            "messageAttributes": {
                key: {
                    "stringValue": value.get("StringValue"),
                    "stringListValues": value.get("StringListValues", []),
                    "binaryListValues": value.get("BinaryListValues", []),
                    "dataType": value.get("DataType"),
                }
                for key, value in message.get("MessageAttributes", {}).items()
            },
        }],
    }
    result = handler(event, None)
    if result.get("failed"):
        return False
    sqs.delete_message(QueueUrl=queue_url, ReceiptHandle=message["ReceiptHandle"])
    return True


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--max-messages", type=int, default=10)
    parser.add_argument("--wait", type=int, default=2)
    args = parser.parse_args()
    endpoint = os.environ.get("LOCALSTACK_ENDPOINT", "http://localhost:4566").rstrip("/")
    queue_name = os.environ.get("LOCAL_WEBHOOK_QUEUE_NAME", "ghn-analytics-local-webhook.fifo")
    sqs = boto3.client(
        "sqs", endpoint_url=endpoint, region_name=REGION,
        aws_access_key_id="test", aws_secret_access_key="test",
    )
    queue_url = sqs.get_queue_url(QueueName=queue_name)["QueueUrl"]
    os.environ.update({
        "AWS_ENDPOINT_URL": endpoint,
        "AWS_DEFAULT_REGION": REGION,
        "AWS_ACCESS_KEY_ID": "test",
        "AWS_SECRET_ACCESS_KEY": "test",
        "ORDERS_TABLE_NAME": os.environ.get("LOCAL_ORDERS_TABLE_NAME", "ghn-analytics-local-orders"),
        "MINIO_BRONZE_BUCKET": os.environ.get("MINIO_BRONZE_BUCKET", "ghn-analytics-bronze"),
        "MINIO_ENDPOINT": os.environ.get("MINIO_ENDPOINT", "http://localhost:9000"),
        "MINIO_ACCESS_KEY": os.environ.get("MINIO_ACCESS_KEY", "admin"),
        "MINIO_SECRET_KEY": os.environ.get("MINIO_SECRET_KEY", "password123"),
        "TRINO_ENDPOINT": os.environ.get("TRINO_ENDPOINT", "http://localhost:8080"),
        "DLQ_URL": "",
    })
    sys.path.insert(0, str(ROOT / "src"))
    sys.path.insert(0, str(ROOT / "src" / "lambda" / "processor"))
    import handler

    table_name = os.environ["ORDERS_TABLE_NAME"]
    handler.ORDERS_TABLE = table_name
    handler._clients["sqs"] = sqs
    handler._clients["table"] = boto3.resource(
        "dynamodb", endpoint_url=endpoint, region_name=REGION,
        aws_access_key_id="test", aws_secret_access_key="test",
    ).Table(table_name)
    processed = 0
    for _ in range(max(args.max_messages, 0)):
        if not consume_one(sqs, queue_url, handler.lambda_handler, wait=args.wait):
            break
        processed += 1
    print(f"[PASS] Processor consumed {processed} message(s) from {queue_name}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
