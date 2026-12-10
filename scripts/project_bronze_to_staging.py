#!/usr/bin/env python3
"""Project Bronze event metadata and MinIO JSON records into staging."""
from __future__ import annotations

import argparse
import importlib.util
import json
import os
import re
import sys
from datetime import UTC, datetime
from decimal import Decimal, InvalidOperation
from functools import lru_cache
from pathlib import Path
from typing import Any
from urllib.parse import urlsplit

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


ORDER_CODE_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$")
QUARANTINE_COLUMNS = (
    "event_id",
    "order_code",
    "status",
    "source",
    "failed_rules",
    "error_detail",
    "ingest_time",
    "quarantined_at",
    "raw_sha256",
    "raw_uri",
)


def validate_bronze_record(order: Any) -> list[tuple[str, str]]:
    """Return Data Quality violations `(rule_code, detail)` for a Bronze JSON record."""
    if not isinstance(order, dict):
        return [("INVALID_DATA_TYPE", f"expected JSON object, got {type(order).__name__}")]

    violations: list[tuple[str, str]] = []
    raw_code = order.get("order_code")
    code = str(raw_code).strip() if raw_code not in (None, "") else ""
    if not code:
        violations.append(("MISSING_REQUIRED_FIELD", "missing order_code"))
    elif ".." in code or not ORDER_CODE_RE.fullmatch(code):
        violations.append(("INVALID_DATA_TYPE", f"invalid order_code={raw_code!r}"))

    raw_status = order.get("status")
    status = str(raw_status).strip() if raw_status not in (None, "") else ""
    tf = _transformer_module()
    known_statuses = (
        set(tf.STATUS_NORMALISATION.keys())
        | set(tf.STATUS_NORMALISATION.values())
        | set(tf.TERMINAL_STATUSES)
        | set(tf.PHASE_RANK.keys())
    )
    if not status:
        violations.append(("MISSING_REQUIRED_FIELD", "missing status"))
    elif status not in known_statuses:
        violations.append(("UNKNOWN_STATUS", f"unknown status={raw_status!r}"))

    raw_created = order.get("created_at")
    created_dt = None
    if raw_created in (None, ""):
        violations.append(("MISSING_REQUIRED_FIELD", "missing created_at"))
    else:
        try:
            created_iso = ts(raw_created)
            created_dt = tf._parse_ts(created_iso)
        except (TypeError, ValueError):
            created_dt = None
        if created_dt is None:
            violations.append(("INVALID_DATA_TYPE", f"unparseable created_at={raw_created!r}"))

    delivered_dt = None
    for ts_field in ("updated_at", "delivered_at"):
        raw_ts = order.get(ts_field)
        if raw_ts not in (None, ""):
            try:
                parsed_iso = ts(raw_ts)
                parsed_dt = tf._parse_ts(parsed_iso)
            except (TypeError, ValueError):
                parsed_dt = None
            if parsed_dt is None:
                violations.append(("INVALID_DATA_TYPE", f"unparseable {ts_field}={raw_ts!r}"))
            elif ts_field == "delivered_at":
                delivered_dt = parsed_dt

    decimal_ranges = (
        ("weight", Decimal("0"), Decimal("1000000")),
        ("shipping_fee", Decimal("0"), Decimal("100000000")),
        ("cod_amount", Decimal("0"), Decimal("500000000")),
        ("lead_time_hours", Decimal("0"), Decimal("720")),
    )
    explicit_lead: Decimal | None = None
    for field_name, min_val, max_val in decimal_ranges:
        raw_val = order.get(field_name)
        if raw_val in (None, ""):
            continue
        parsed_num = num(raw_val)
        if parsed_num is None or not parsed_num.is_finite():
            violations.append(("INVALID_DATA_TYPE", f"{field_name}={raw_val!r} is not a finite number"))
            continue
        if parsed_num < min_val or parsed_num > max_val:
            violations.append(
                ("OUT_OF_RANGE", f"{field_name}={parsed_num} outside [{min_val}, {max_val}]")
            )
        elif field_name == "lead_time_hours":
            explicit_lead = parsed_num

    if (
        explicit_lead is None
        and created_dt is not None
        and delivered_dt is not None
        and delivered_dt >= created_dt
    ):
        computed_hours = Decimal(str(round((delivered_dt - created_dt).total_seconds() / 3600, 2)))
        if computed_hours > Decimal("720"):
            violations.append(
                ("OUT_OF_RANGE", f"computed lead_time_hours={computed_hours} exceeds 720")
            )

    int_ranges = (
        ("from_province_id", 0, 100000),
        ("to_province_id", 0, 100000),
        ("to_district_id", 0, 1000000),
        ("service_type_id", 0, 1000),
        ("payment_type_id", 0, 1000),
    )
    for field_name, min_int, max_int in int_ranges:
        raw_val = order.get(field_name)
        if raw_val in (None, ""):
            continue
        parsed_int = int_or_none(raw_val)
        if parsed_int is None or (isinstance(raw_val, float) and not raw_val.is_integer()):
            violations.append(("INVALID_DATA_TYPE", f"{field_name}={raw_val!r} is not an integer"))
            continue
        if parsed_int < min_int or parsed_int > max_int:
            violations.append(
                ("OUT_OF_RANGE", f"{field_name}={parsed_int} outside [{min_int}, {max_int}]")
            )

    return violations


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
    if lead_time is not None and lead_time < 0:
        lead_time = None
    if (
        lead_time is None
        and created_dt is not None
        and delivered_dt is not None
        and delivered_dt >= created_dt
    ):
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
    default_bucket = os.environ.get("MINIO_BRONZE_BUCKET", "warehouse")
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

    try:
        rows = execute_sql(
            "SELECT event_id, source, ingest_date, ingest_time, raw_uri, raw_sha256 "
            f"FROM iceberg.bronze_staging.ghn_events {bronze_filter}"
        )
    except RuntimeError as exc:
        if "does not exist" in str(exc):
            rows = []
        else:
            raise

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
    quarantined = 0
    for event_id, source, ingest_date, ingest_time, raw_uri, raw_sha256 in rows:
        parsed_uri = urlsplit(str(raw_uri))
        obj_bucket = parsed_uri.netloc or default_bucket
        key = parsed_uri.path.lstrip("/")
        raw_body = s3.get_object(Bucket=obj_bucket, Key=key)["Body"].read()
        try:
            order = json.loads(raw_body)
            violations = validate_bronze_record(order)
        except json.JSONDecodeError as exc:
            order = {}
            violations = [("INVALID_JSON", f"malformed JSON payload: {exc.msg}")]

        if violations:
            rule_codes = ",".join(dict.fromkeys(code for code, _ in violations))
            detail_msg = "; ".join(f"{code}: {msg}" for code, msg in violations)[:1000]
            ingest_iso = ts(ingest_time)
            q_cols = ", ".join(QUARANTINE_COLUMNS)
            q_updates = ", ".join(
                f"{c} = s.{c}" for c in QUARANTINE_COLUMNS if c != "event_id"
            )
            q_inserts = ", ".join(f"s.{c}" for c in QUARANTINE_COLUMNS)
            q_vals = [
                q(str(event_id)),
                q(str(order.get("order_code") or "")) if isinstance(order, dict) and order.get("order_code") is not None else "NULL",
                q(str(order.get("status") or "")) if isinstance(order, dict) and order.get("status") is not None else "NULL",
                q(str(source)),
                q(rule_codes),
                q(detail_msg),
                f"from_iso8601_timestamp({q(ingest_iso)})" if ingest_iso else "current_timestamp",
                "current_timestamp",
                q(str(raw_sha256)),
                q(str(raw_uri)),
            ]
            execute_sql(
                f"MERGE INTO iceberg.bronze_staging.quarantine_records t "
                f"USING (VALUES ({', '.join(q_vals)})) s ({q_cols}) "
                f"ON t.event_id = s.event_id "
                f"WHEN MATCHED THEN UPDATE SET {q_updates} "
                f"WHEN NOT MATCHED THEN INSERT ({q_cols}) VALUES ({q_inserts})"
            )
            quarantined += 1
            continue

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
        f"[PASS] Bronze projection complete: scanned={scanned} projected={projected} "
        f"quarantined={quarantined} skipped={skipped}{suffix}"
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
