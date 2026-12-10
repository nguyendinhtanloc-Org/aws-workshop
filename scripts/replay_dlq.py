#!/usr/bin/env python3
"""Replay failed records from a DLQ back into the pipeline.

Usage:
    python3 scripts/replay_dlq.py <dlq-url> [--target-queue-url <fifo-url>] [--limit 100] [--dry-run]

A DLQ message holds either a rejected record envelope `{source, reason, order}`
(from Processor explicit DLQ routing) or a raw SQS FIFO order payload (from SQS
redrive). When `--target-queue-url` (or `WEBHOOK_SQS_URL`) is set, records are
re-queued directly onto the webhook FIFO queue; otherwise an archive copy is
written under `raw/replay/` in the raw S3 bucket.

The message is deleted from the DLQ only after the re-publish succeeds.
"""
from __future__ import annotations

import argparse
import hashlib
import json
import os
import re
import sys
from datetime import UTC, datetime
from typing import Any

import boto3

SENSITIVE_PREVIEW_KEYS = frozenset(
    {
        "to_name",
        "to_phone",
        "to_address",
        "from_name",
        "from_phone",
        "from_address",
        "toname",
        "tophone",
        "toaddress",
        "fromname",
        "fromphone",
        "fromaddress",
        "shippername",
        "shipperphone",
    }
)


def _sanitize_order_preview(order: dict[str, Any]) -> dict[str, Any]:
    """Redact PII fields before printing a dry-run preview to terminal/CI logs."""
    return {
        k: ("[MASKED]" if str(k).lower() in SENSITIVE_PREVIEW_KEYS and v not in (None, "") else v)
        for k, v in order.items()
    }


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("dlq_url")
    parser.add_argument(
        "--target-queue-url",
        default=os.environ.get("WEBHOOK_SQS_URL", ""),
        help="SQS FIFO queue URL to replay orders into (defaults to WEBHOOK_SQS_URL)",
    )
    parser.add_argument(
        "--bucket",
        default=os.environ.get("RAW_BUCKET_NAME", "ghn-analytics-dev-raw"),
        help="raw bucket to archive replayed payloads when no target queue is set",
    )
    parser.add_argument("--limit", type=int, default=100)
    parser.add_argument("--dry-run", action="store_true")
    args = parser.parse_args()

    sqs = boto3.client("sqs")
    s3 = boto3.client("s3")

    queue = sqs.get_queue_attributes(
        QueueUrl=args.dlq_url, AttributeNames=["ApproximateNumberOfMessages"]
    )
    depth = int(queue["Attributes"].get("ApproximateNumberOfMessages", 0))
    print(f"DLQ depth: {depth} message(s)")
    if depth == 0:
        return 0

    replayed = 0
    failed = 0
    while replayed + failed < args.limit:
        received = sqs.receive_message(
            QueueUrl=args.dlq_url,
            MaxNumberOfMessages=10,
            VisibilityTimeout=60,
            WaitTimeSeconds=2,
        )
        messages = received.get("Messages", [])
        if not messages:
            break

        for message in messages:
            try:
                body = json.loads(message["Body"])
            except json.JSONDecodeError:
                print(f"  ! non-JSON body, keeping for manual review: {message['MessageId']}")
                failed += 1
                continue

            if isinstance(body, dict) and "order" in body and isinstance(body["order"], dict):
                source = str(body.get("source", "dlq"))
                order = body["order"]
                reason = body.get("reason")
            elif isinstance(body, dict) and "order_code" in body:
                source = "sqs_redrive"
                order = body
                reason = "maxReceiveCount exceeded"
            else:
                print(f"  ! unrecognized DLQ payload, keeping for manual review: {message['MessageId']}")
                failed += 1
                continue

            if args.dry_run:
                preview = _sanitize_order_preview(order)
                print(f"  [dry-run] {message['MessageId']} source={source} reason={reason}")
                print(f"            {json.dumps(preview, ensure_ascii=False, default=str)[:160]}")
                replayed += 1
                continue

            if args.target_queue_url:
                raw_code = str(order.get("order_code") or "UNKNOWN").strip()
                safe_group_id = re.sub(r"[^A-Za-z0-9._-]", "_", raw_code)[:64] or "UNKNOWN"
                payload_str = json.dumps(order, ensure_ascii=False, default=str)
                dedup_id = hashlib.sha256(
                    f"replay:{message['MessageId']}:{payload_str}".encode()
                ).hexdigest()
                send_kwargs: dict[str, object] = {
                    "QueueUrl": args.target_queue_url,
                    "MessageBody": payload_str,
                    "MessageAttributes": {
                        "source": {"DataType": "String", "StringValue": "dlq_replay"},
                        "ingest_time": {"DataType": "String", "StringValue": datetime.now(UTC).isoformat()},
                    },
                }
                if args.target_queue_url.endswith(".fifo"):
                    send_kwargs["MessageGroupId"] = safe_group_id
                    send_kwargs["MessageDeduplicationId"] = dedup_id
                sqs.send_message(**send_kwargs)
                print(f"  replayed {message['MessageId']} -> {args.target_queue_url}")
            else:
                key = f"raw/replay/{message['MessageId']}.json"
                s3.put_object(
                    Bucket=args.bucket,
                    Key=key,
                    Body=json.dumps({"source": source, "records": [order]}, ensure_ascii=False).encode("utf-8"),
                    ContentType="application/json",
                )
                print(f"  replayed {message['MessageId']} -> s3://{args.bucket}/{key}")
            sqs.delete_message(QueueUrl=args.dlq_url, ReceiptHandle=message["ReceiptHandle"])
            replayed += 1

    print(f"{'would replay' if args.dry_run else 'replayed'} {replayed} message(s)")
    return 0


if __name__ == "__main__":
    sys.exit(main())
