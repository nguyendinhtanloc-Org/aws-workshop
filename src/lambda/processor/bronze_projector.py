"""AWS Lambda projector: load S3 Raw order envelopes into Athena Iceberg bronze_staging."""
from __future__ import annotations

import hashlib
import json
import logging
import os
from datetime import UTC, date, datetime, timedelta
from decimal import Decimal, InvalidOperation
from typing import Any

from transformer import PHASE_RANK, _compute_delivery_attempt, _parse_ts

from shared.lakehouse import athena_client, run_athena, storage_client

logger = logging.getLogger(__name__)
logger.setLevel(os.environ.get("LOG_LEVEL", "INFO"))

STAGING_COLUMNS = (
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


def _sql_literal(value: Any) -> str:
    if value is None:
        return "NULL"
    if isinstance(value, bool):
        return "TRUE" if value else "FALSE"
    if isinstance(value, int | float | Decimal):
        return str(value)
    return "'" + str(value).replace("'", "''") + "'"


def _to_num(value: Any) -> Decimal | None:
    if value is None or isinstance(value, bool) or value == "":
        return None
    if isinstance(value, Decimal):
        return value
    try:
        return Decimal(str(value))
    except (InvalidOperation, ValueError):
        return None


def _to_int(value: Any) -> int | None:
    if value is None or isinstance(value, bool) or value == "":
        return None
    try:
        return int(value)
    except (TypeError, ValueError):
        return None


def _timestamp_sql(value: str | None) -> str:
    if value is None:
        return "NULL"
    return f"CAST(from_iso8601_timestamp({_sql_literal(value)}) AT TIME ZONE 'UTC' AS timestamp)"


def build_staging_values_sql(
    order: dict[str, Any],
    *,
    raw_uri: str,
    raw_bytes: bytes,
    source: str,
    ingested_at: str | None,
    record_idx: int = 0,
) -> str:
    """Build one SQL VALUES tuple string for `bronze_staging.normalized_orders`."""
    code = str(order["order_code"])
    created_dt = _parse_ts(order.get("created_at"))
    delivered_dt = _parse_ts(order.get("delivered_at"))
    updated_dt = _parse_ts(order.get("updated_at")) or delivered_dt or created_dt or datetime.now(UTC)
    ingest_dt = _parse_ts(ingested_at) or datetime.now(UTC)
    status = str(order.get("status", ""))

    attempt = _compute_delivery_attempt(order, updated_dt)
    phase = int(order["phase_rank"]) if order.get("phase_rank") is not None else PHASE_RANK.get(status, 0)
    lead_time = _to_num(order.get("lead_time_hours"))
    if lead_time is None and created_dt is not None and delivered_dt is not None:
        lead_time = Decimal(str(round((delivered_dt - created_dt).total_seconds() / 3600, 2)))

    event_id = hashlib.sha256(f"{raw_uri}#{record_idx}".encode()).hexdigest()
    raw_sha = hashlib.sha256(raw_bytes).hexdigest()

    created_iso = created_dt.isoformat() if created_dt else None
    updated_iso = updated_dt.isoformat()
    delivered_iso = delivered_dt.isoformat() if delivered_dt else None
    created_date = created_iso[:10] if created_iso else None

    raw_shop_id = order.get("shop_id")
    shop_id = str(raw_shop_id).strip() if raw_shop_id not in (None, "") else None

    values = [
        _sql_literal(event_id),
        _sql_literal(code),
        _sql_literal(order.get("client_order_code")),
        _sql_literal(shop_id),
        _sql_literal(status),
        _sql_literal(order.get("event_type")),
        _sql_literal(source),
        _timestamp_sql(created_iso),
        _timestamp_sql(updated_iso),
        _timestamp_sql(delivered_iso),
        f"DATE {_sql_literal(created_date)}" if created_date else "NULL",
        _sql_literal(attempt),
        _sql_literal(phase),
        _sql_literal(_to_num(order.get("weight"))),
        _sql_literal(_to_num(order.get("shipping_fee"))),
        _sql_literal(_to_num(order.get("cod_amount"))),
        _sql_literal(lead_time),
        _sql_literal(order.get("to_name")),
        _sql_literal(order.get("to_phone")),
        _sql_literal(order.get("to_address")),
        _sql_literal(_to_int(order.get("from_province_id"))),
        _sql_literal(_to_int(order.get("to_province_id"))),
        _sql_literal(_to_int(order.get("to_district_id"))),
        _sql_literal(_to_int(order.get("service_type_id"))),
        _sql_literal(_to_int(order.get("payment_type_id"))),
        _sql_literal(raw_uri),
        _sql_literal(raw_sha),
        _timestamp_sql(ingest_dt.isoformat()),
    ]
    return f"({', '.join(values)})"


def lambda_handler(event: dict[str, Any], context: Any) -> dict[str, Any]:
    """Project S3 Raw webhook/reconciliation envelopes into Athena bronze_staging."""
    requested_day = (event or {}).get("date")
    day = date.fromisoformat(requested_day) if requested_day else datetime.now(UTC).date()
    first_day = day if requested_day else day - timedelta(days=1)
    raw_bucket = os.environ["RAW_BUCKET_NAME"]
    workgroup = os.environ.get("ATHENA_WORKGROUP", "ghn-analytics")

    s3 = storage_client()
    athena = athena_client()

    webhook_days = [day] if first_day == day else [first_day, day]
    prefixes = (*[f"raw/webhook/{d}/" for d in webhook_days], "raw/reconciliation/")
    tuples: list[str] = []
    scanned_objects = 0

    for prefix in prefixes:
        paginator = s3.get_paginator("list_objects_v2")
        for page in paginator.paginate(Bucket=raw_bucket, Prefix=prefix):
            for obj in page.get("Contents", []):
                if prefix == "raw/reconciliation/" and not first_day <= obj["LastModified"].date() <= day:
                    continue
                key = str(obj["Key"])
                scanned_objects += 1
                raw_bytes = s3.get_object(Bucket=raw_bucket, Key=key)["Body"].read()
                payload = json.loads(raw_bytes)
                records = payload.get("records", [payload]) if isinstance(payload, dict) else list(payload)
                ingested_at = payload.get("ingested_at") if isinstance(payload, dict) else None
                source = "ghn_reconciliation" if "reconciliation/" in key else "ghn_webhook"
                for idx, order in enumerate(records):
                    if isinstance(order, dict) and order.get("order_code"):
                        tuples.append(
                            build_staging_values_sql(
                                order,
                                raw_uri=f"s3://{raw_bucket}/{key}",
                                raw_bytes=raw_bytes,
                                source=source,
                                ingested_at=ingested_at,
                                record_idx=idx,
                            )
                        )

    col_list = ", ".join(STAGING_COLUMNS)
    insert_list = ", ".join(f"s.{c}" for c in STAGING_COLUMNS)
    batch_size = 25
    for start in range(0, len(tuples), batch_size):
        chunk = ", ".join(tuples[start : start + batch_size])
        merge_sql = (
            f"MERGE INTO bronze_staging.normalized_orders t "
            f"USING (VALUES {chunk}) s ({col_list}) "
            f"ON t.event_id = s.event_id "
            f"WHEN NOT MATCHED THEN INSERT ({col_list}) VALUES ({insert_list})"
        )
        run_athena(merge_sql, client=athena, workgroup=workgroup, database="bronze_staging")

    logger.info("bronze projection complete date=%s objects=%s rows=%s", day, scanned_objects, len(tuples))
    return {"date": day.isoformat(), "scanned_objects": scanned_objects, "projected_rows": len(tuples)}

