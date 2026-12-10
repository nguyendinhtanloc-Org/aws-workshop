#!/usr/bin/env python3
"""Replay failed records from a DLQ back into the pipeline.

Usage:
    python3 scripts/replay_dlq.py <dlq-url> [--target-queue-url <fifo-url>] [--limit 100] [--dry-run]
    python3 scripts/replay_dlq.py <dlq-url> --quarantine [--bucket <raw-bucket>] [--limit 100] [--dry-run]

A DLQ message holds either a rejected record envelope `{source, reason, order}`
(from Processor explicit DLQ routing) or a raw SQS FIFO order payload (from SQS
redrive). When `--target-queue-url` (or `WEBHOOK_SQS_URL`) is set, records are
re-queued directly onto the webhook FIFO queue; otherwise an archive copy is
written under `raw/replay/` in the raw S3 bucket.

When `--quarantine` is passed, unrecoverable poison-pill messages (including
malformed non-JSON or unrecognized payloads) are archived to
`s3://<bucket>/raw/quarantine/YYYY-MM-DD/<message_id>.json` (following RawBucket
30d hot -> Glacier -> 365d expiry) and deleted from the DLQ only after S3 upload
succeeds.

The message is deleted from the DLQ only after the re-publish or quarantine succeeds.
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


def quarantine_dlq_message(
    s3_client: Any,
    *,
    bucket: str,
    dlq_url: str,
    message_id: str,
    raw_body: str,
    reason: str,
    now: datetime | None = None,
) -> str:
    """Archive an unrecoverable DLQ poison pill to S3 raw/quarantine/YYYY-MM-DD/."""
    ts = now or datetime.now(UTC)
    key = f"raw/quarantine/{ts:%Y-%m-%d}/{message_id}.json"
    envelope = {
        "quarantined_at": ts.isoformat(),
        "dlq_url": dlq_url,
        "message_id": message_id,
        "reason": reason,
        "raw_body": raw_body,
    }
    s3_client.put_object(
        Bucket=bucket,
        Key=key,
        Body=json.dumps(envelope, ensure_ascii=False, default=str).encode("utf-8"),
        ContentType="application/json",
    )
    return key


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
        help="raw bucket to archive replayed or quarantined payloads",
    )
    parser.add_argument(
        "--quarantine",
        action="store_true",
        help="archive unrecoverable poison-pill messages to s3://<bucket>/raw/quarantine/YYYY-MM-DD/ and purge from DLQ",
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
            if args.quarantine:
                raw_body = str(message.get("Body", ""))
                try:
                    parsed = json.loads(raw_body)
                    reason = (
                        str(parsed.get("reason") or "poison_pill_quarantined")
                        if isinstance(parsed, dict)
                        else "non_object_json_quarantined"
                    )
                except json.JSONDecodeError:
                    reason = "malformed_json_quarantined"
                if args.dry_run:
                    print(f"  [dry-run] would quarantine {message['MessageId']} reason={reason}")
                    replayed += 1
                    continue
                q_key = quarantine_dlq_message(
                    s3,
                    bucket=args.bucket,
                    dlq_url=args.dlq_url,
                    message_id=str(message["MessageId"]),
                    raw_body=raw_body,
                    reason=reason,
                )
                sqs.delete_message(QueueUrl=args.dlq_url, ReceiptHandle=message["ReceiptHandle"])
                print(f"  quarantined {message['MessageId']} -> s3://{args.bucket}/{q_key}")
                replayed += 1
                continue

            try:
                body = json.loads(message["Body"])
            except json.JSONDecodeError:
                print(f"  ! non-JSON body, keeping for manual review (use --quarantine to archive): {message['MessageId']}")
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

    action_word = "quarantine" if args.quarantine else "replay"
    past_word = "quarantined" if args.quarantine else "replayed"
    print(f"{'would ' + action_word if args.dry_run else past_word} {replayed} message(s)")
    return 0


if __name__ == "__main__":
    sys.exit(main())
