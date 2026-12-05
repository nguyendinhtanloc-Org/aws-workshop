#!/usr/bin/env python3
"""Project Bronze event metadata and MinIO JSON records into staging."""
from __future__ import annotations

import argparse
import importlib.util
import json
import os
import sys
from datetime import UTC, datetime
from decimal import Decimal, InvalidOperation
from functools import lru_cache
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT / "src") not in sys.path:
    sys.path.append(str(ROOT / "src"))

from shared.trino_client import execute_sql  # noqa: E402


@lru_cache(maxsize=1)
def _transformer_module() -> Any:
    spec = importlib.util.spec_from_file_location(
        "_processor_transformer",
        ROOT / "src" / "lambda" / "processor" / "transformer.py",
    )
    if spec is None or spec.loader is None:
        raise RuntimeError("cannot load processor transformer module")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def q(value: Any) -> str:
    if value is None:
        return "NULL"
    if isinstance(value, bool):
        return "TRUE" if value else "FALSE"
    if isinstance(value, int | float | Decimal):
        return str(value)
    return "'" + str(value).replace("'", "''") + "'"


def num(value: Any) -> Decimal | None:
    if value is None or isinstance(value, bool) or value == "":
        return None
    if isinstance(value, Decimal):
        return value
    try:
        return Decimal(str(value))
    except (InvalidOperation, ValueError):
        return None


def int_or_none(value: Any) -> int | None:
    if value is None or isinstance(value, bool) or value == "":
        return None
    try:
        return int(value)
    except (TypeError, ValueError):
        return None


def ts(value: Any) -> str | None:
    if not value:
        return None
    text = str(value).strip()
    # Trino returns TIMESTAMP WITH TIME ZONE values as `YYYY-MM-DD HH:MM:SS UTC`.
    if text.endswith(" UTC"):
        text = text[:-4] + "+00:00"
    parsed = datetime.fromisoformat(text.replace("Z", "+00:00"))
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=UTC)
    return parsed.astimezone(UTC).isoformat()


def project_record(
    order: dict[str, Any],
    *,
    event_id: str,
    source: str,
    ingest_time: Any,
    raw_uri: str,
    raw_sha256: str,
) -> dict[str, Any]:
    """Flatten one normalized Bronze order JSON + metadata into staging columns."""
    code = str(order["order_code"])
    created_iso = ts(order.get("created_at"))
    delivered_iso = ts(order.get("delivered_at"))
    updated_iso = ts(order.get("updated_at")) or delivered_iso or created_iso
    status = str(order.get("status", ""))

    tf = _transformer_module()
    created_dt = tf._parse_ts(created_iso)
    delivered_dt = tf._parse_ts(delivered_iso)
    updated_dt = tf._parse_ts(updated_iso) or created_dt or datetime.now(UTC)

    delivery_attempt = tf._compute_delivery_attempt(order, updated_dt)
    phase_rank = (
        int(order["phase_rank"])
        if order.get("phase_rank") is not None
        else tf.PHASE_RANK.get(status, 0)
    )

    lead_time = num(order.get("lead_time_hours"))
    if lead_time is None and created_dt is not None and delivered_dt is not None:
        lead_time = Decimal(str(round((delivered_dt - created_dt).total_seconds() / 3600, 2)))

    raw_shop_id = order.get("shop_id")
    shop_id = str(raw_shop_id).strip() if raw_shop_id not in (None, "") else None

    return {
        "event_id": str(event_id),
        "order_code": code,
        "client_order_code": order.get("client_order_code"),
        "shop_id": shop_id,
        "status": status,
        "event_type": order.get("event_type"),
        "source": str(source),
        "created_at": created_iso,
        "updated_at": updated_iso,
        "delivered_at": delivered_iso,
        "created_date": created_iso[:10] if created_iso else None,
        "delivery_attempt": delivery_attempt,
        "phase_rank": phase_rank,
        "weight": num(order.get("weight")),
        "shipping_fee": num(order.get("shipping_fee")),
        "cod_amount": num(order.get("cod_amount")),
        "lead_time_hours": lead_time,
        "to_name": order.get("to_name"),
        "to_phone": order.get("to_phone"),
        "to_address": order.get("to_address"),
        "from_province_id": int_or_none(order.get("from_province_id")),
        "to_province_id": int_or_none(order.get("to_province_id")),
        "to_district_id": int_or_none(order.get("to_district_id")),
        "service_type_id": int_or_none(order.get("service_type_id")),
        "payment_type_id": int_or_none(order.get("payment_type_id")),
        "raw_uri": str(raw_uri),
        "raw_sha256": str(raw_sha256),
        "ingest_time": ts(ingest_time),
    }


def main() -> int:
    import boto3
    from botocore.config import Config

    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--date",
        help="project events whose created_date or ingest_date matches YYYY-MM-DD (default: all)",
    )
    args = parser.parse_args()

    endpoint = os.environ.get("MINIO_ENDPOINT", "http://localhost:9000")
    access = os.environ.get("MINIO_ACCESS_KEY", "admin")
    secret = os.environ.get("MINIO_SECRET_KEY", "password123")
    bucket = os.environ.get("MINIO_BRONZE_BUCKET", "ghn-analytics-bronze")
    s3 = boto3.client(
        "s3",
        endpoint_url=endpoint,
        aws_access_key_id=access,
        aws_secret_access_key=secret,
        region_name="us-east-1",
        config=Config(s3={"addressing_style": "path"}),
    )

    if args.date:
        bronze_filter = (
            f"WHERE ingest_date >= DATE {q(args.date)} OR event_date = DATE {q(args.date)}"
        )
    else:
        bronze_filter = ""

    rows = execute_sql(
        "SELECT event_id, source, ingest_date, ingest_time, raw_uri, raw_sha256 "
        f"FROM iceberg.bronze.ghn_events {bronze_filter}"
    )

    columns = (
        "event_id",
        "order_code",
        "client_order_code",
        "shop_id",
        "status",
        "event_type",
        "source",
        "created_at",
        "updated_at",
        "delivered_at",
        "created_date",
        "delivery_attempt",
        "phase_rank",
        "weight",
        "shipping_fee",
        "cod_amount",
        "lead_time_hours",
        "to_name",
        "to_phone",
        "to_address",
        "from_province_id",
        "to_province_id",
        "to_district_id",
        "service_type_id",
        "payment_type_id",
        "raw_uri",
        "raw_sha256",
        "ingest_time",
    )

    scanned = len(rows)
    projected = 0
    skipped = 0
    for event_id, source, ingest_date, ingest_time, raw_uri, raw_sha256 in rows:
        key = str(raw_uri).split(f"s3://{bucket}/", 1)[-1]
        order = json.loads(s3.get_object(Bucket=bucket, Key=key)["Body"].read())
        staged = project_record(
            order,
            event_id=str(event_id),
            source=str(source),
            ingest_time=ingest_time,
            raw_uri=str(raw_uri),
            raw_sha256=str(raw_sha256),
        )
        if (
            args.date
            and staged["created_date"] != args.date
            and str(ingest_date) != args.date
        ):
            skipped += 1
            continue

        values = [
            q(staged["event_id"]),
            q(staged["order_code"]),
            q(staged["client_order_code"]),
            q(staged["shop_id"]),
            q(staged["status"]),
            q(staged["event_type"]),
            q(staged["source"]),
            f"from_iso8601_timestamp({q(staged['created_at'])})" if staged["created_at"] else "NULL",
            f"from_iso8601_timestamp({q(staged['updated_at'])})" if staged["updated_at"] else "NULL",
            f"from_iso8601_timestamp({q(staged['delivered_at'])})" if staged["delivered_at"] else "NULL",
            f"DATE {q(staged['created_date'])}" if staged["created_date"] else "NULL",
            q(staged["delivery_attempt"]),
            q(staged["phase_rank"]),
            q(staged["weight"]),
            q(staged["shipping_fee"]),
            q(staged["cod_amount"]),
            q(staged["lead_time_hours"]),
            q(staged["to_name"]),
            q(staged["to_phone"]),
            q(staged["to_address"]),
            q(staged["from_province_id"]),
            q(staged["to_province_id"]),
            q(staged["to_district_id"]),
            q(staged["service_type_id"]),
            q(staged["payment_type_id"]),
            q(staged["raw_uri"]),
            q(staged["raw_sha256"]),
            f"from_iso8601_timestamp({q(staged['ingest_time'])})"
            if staged["ingest_time"]
            else "current_timestamp",
        ]
        col_list = ", ".join(columns)
        update_list = ", ".join(f"{c} = s.{c}" for c in columns if c != "event_id")
        insert_list = ", ".join(f"s.{c}" for c in columns)
        execute_sql(
            f"MERGE INTO iceberg.bronze_staging.normalized_orders t "
            f"USING (VALUES ({', '.join(values)})) s ({col_list}) "
            f"ON t.event_id = s.event_id "
            f"WHEN MATCHED THEN UPDATE SET {update_list} "
            f"WHEN NOT MATCHED THEN INSERT ({col_list}) VALUES ({insert_list})"
        )
        projected += 1

    suffix = f" for {args.date}" if args.date else ""
    print(
        f"[PASS] Bronze projection complete: scanned={scanned} projected={projected} skipped={skipped}{suffix}"
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
